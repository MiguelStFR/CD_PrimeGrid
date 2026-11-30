"""Medições reproduzíveis, sem pressupor aceleração com mais executores."""

import asyncio
import csv
import json
import math
import os
import platform
import socket
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import grpc

from primegrid.models import JobSpec
from primegrid.proto import primegrid_pb2 as pb
from primegrid.rpc import RpcClient, call_leader
from primegrid.sieve import count_range


class LocalCluster:
    def __init__(self, folder: Path, workers: int):
        self.folder, self.workers = folder, workers
        self.servers = max(2, workers)
        self.processes = []
        self.logs = []
        self.endpoints = []

    async def start(self, client):
        self.folder.mkdir(parents=True)
        sockets = [socket.socket() for _ in range(self.servers)]
        try:
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            ports = [sock.getsockname()[1] for sock in sockets]
        finally:
            for sock in sockets:
                sock.close()
        self.endpoints = [f"127.0.0.1:{port}" for port in ports]
        config = self.folder / "nodes.json"
        config.write_text(json.dumps({"nodes": [
            {"id": i + 1, "host": "127.0.0.1", "port": port} for i, port in enumerate(ports)
        ], "data_dir": str((self.folder / "data").resolve())}), encoding="utf-8")
        for i in range(self.servers):
            log = (self.folder / f"node_{i + 1}.jsonl").open("w", encoding="utf-8")
            self.logs.append(log)
            command = [sys.executable, "-m", "primegrid", "node", "--config", str(config.resolve()), "--id", str(i + 1)]
            if i >= self.workers:
                command.append("--coordinator-only")
            self.processes.append(subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0,
                env={**os.environ, "PYTHONUNBUFFERED": "1"}))
        deadline = time.perf_counter() + 60
        while time.perf_counter() < deadline:
            if any(p.poll() is not None for p in self.processes):
                raise ValueError(f"nó do benchmark encerrou; veja {self.folder}")
            try:
                statuses = [await client.call(e, "GetStatus", pb.StatusQuery(local_only=True), timeout=0.5) for e in self.endpoints]
                if all(s.HasField("leader") and s.leader.node_id == self.servers for s in statuses):
                    return
            except grpc.aio.AioRpcError:
                pass
            await asyncio.sleep(0.1)
        raise ValueError("timeout na eleição do benchmark")

    def failure_events(self):
        return sum(1 for path in self.folder.glob("*.jsonl") for line in path.read_text(encoding="utf-8").splitlines()
            if line.startswith("{") and json.loads(line).get("event") in ("leader_suspected", "lease_expired"))

    async def close(self):
        for process in self.processes:
            if process.poll() is None:
                if sys.platform == "win32":
                    await asyncio.to_thread(subprocess.run, ["taskkill", "/PID", str(process.pid), "/T", "/F"], capture_output=True)
                else:
                    process.send_signal(2)
                try:
                    await asyncio.to_thread(process.wait, timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait)
        for log in self.logs:
            log.close()


async def measure(client, endpoints, spec, timeout):
    # Inclui submissão, persistência, SyncJob, RPCs e espera pelo resultado;
    # exclui partida/eleição do cluster e o cálculo de referência sequencial.
    started = time.perf_counter()
    job = await call_leader(client, endpoints[0], "StartJob", pb.StartRequest(
        start=spec.start, end=spec.end, chunk_size=spec.chunk_size, mode="count"))
    while time.perf_counter() - started < timeout:
        response = None
        for endpoint in endpoints:
            try:
                response = await call_leader(client, endpoint, "GetResult", pb.Empty())
                break
            except grpc.aio.AioRpcError as exc:
                if exc.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                    raise
        if response is not None and response.job_id == job.job_id:
            if response.state == "failed":
                raise ValueError("job do benchmark falhou")
            if response.state == "completed":
                return response, time.perf_counter() - started
        await asyncio.sleep(0.02)
    raise ValueError("timeout no job do benchmark")


async def benchmark(args):
    spec = JobSpec(args.start, args.end, args.chunk_size)
    if args.runs < 3:
        raise ValueError("benchmark exige pelo menos 3 repetições")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        raise ValueError("timeout deve ser positivo")
    if args.node and (len(set(args.node)) < 2 or not args.hardware):
        raise ValueError("LAN exige ao menos dois endpoints distintos e --hardware com a descrição de cada máquina")
    hardware = args.hardware or json.dumps({"host": platform.node(), "cpu": platform.processor(),
        "logical_cpus": os.cpu_count(), "os": platform.platform(), "python": platform.python_version()})
    total = (spec.end - spec.start + spec.chunk_size) // spec.chunk_size
    args.csv.parent.mkdir(parents=True, exist_ok=True)
    artifacts = args.csv.parent / f"{args.csv.stem}_artifacts_{uuid4().hex[:8]}"
    rows = []
    fields = ["scenario", "run", "start", "end", "chunk_size", "duration_sec", "prime_count",
        "completed_chunks", "compute_nodes", "server_processes", "hardware", "failure_events",
        "speedup", "job_id", "environment", "artifacts"]
    baseline = []
    # Grava incrementalmente: medições concluídas sobrevivem a falhas posteriores.
    with args.csv.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()

        def record(**values):
            row = dict(start=spec.start, end=spec.end, chunk_size=spec.chunk_size,
                hardware=hardware, failure_events=0, job_id="", environment="LAN" if args.node else "local_single_host",
                artifacts=str(artifacts))
            row.update(values)
            writer.writerow(row)
            output.flush()
            rows.append(row)

        for run in range(1, args.runs + 1):
            started = time.perf_counter()
            count = count_range(spec.start, spec.end, spec.chunk_size)
            duration = time.perf_counter() - started
            baseline.append((count, duration))
            record(scenario="sequential", run=run, duration_sec=duration, prime_count=count,
                completed_chunks=total, compute_nodes=1, server_processes=0, speedup=1)
        scenarios = [None] if args.node else [1, 2, 3]
        for workers in scenarios:
            client, cluster = RpcClient(), None
            try:
                if workers is not None:
                    cluster = LocalCluster(artifacts / f"workers_{workers}", workers)
                    await cluster.start(client)
                    endpoints, servers = cluster.endpoints, cluster.servers
                else:
                    endpoints, servers = args.node, len(set(args.node))
                    statuses = [await client.call(e, "GetStatus", pb.StatusQuery(local_only=True)) for e in endpoints]
                    if len({s.leader.node_id for s in statuses if s.HasField("leader")}) != 1:
                        raise ValueError("nós LAN não reconhecem o mesmo líder")
                    workers = servers
                for run, (expected, sequential_time) in enumerate(baseline, 1):
                    before = cluster.failure_events() if cluster else 0
                    result, duration = await measure(client, endpoints, spec, args.timeout)
                    if result.prime_count != expected or result.completed_chunks != total or result.primes:
                        raise ValueError("benchmark distribuído diverge da referência sequencial")
                    record(scenario="one_worker_with_metadata_replica" if workers == 1 else "distributed",
                        run=run, duration_sec=duration, prime_count=result.prime_count, completed_chunks=result.completed_chunks,
                        compute_nodes=workers, server_processes=servers, speedup=sequential_time / duration,
                        job_id=result.job_id, failure_events=cluster.failure_events() - before if cluster else "see_node_logs")
            finally:
                await client.close()
                if cluster:
                    await cluster.close()
    return {"csv": str(args.csv), "measurements": len(rows), "artifacts": str(artifacts),
            "environment": "LAN" if args.node else "local_single_host"}
