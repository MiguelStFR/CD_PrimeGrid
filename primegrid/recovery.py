"""Heartbeats, snapshots e reconstrução; o algoritmo permanece independente."""

import asyncio
import time
from dataclasses import replace

import grpc

from primegrid.events import event
from primegrid.leader import LeaderQueue
from primegrid.models import SegmentResult
from primegrid.proto import primegrid_pb2 as pb
from primegrid.rpc import job_message, job_record, result_message


class Recovery:
    def expire_leases(self):
        if self.queue:
            for chunk_id in self.queue.expire(time.monotonic()):
                event(self.node_id, "lease_expired", chunk_id=chunk_id)

    def leadership_changed(self, leader_id):
        if getattr(self, "_applied_leader", None) == leader_id:
            return
        self._applied_leader = leader_id
        task = getattr(self, "recovery_task", None)
        if task is not None and not task.done():
            task.cancel()
        self.queue = None
        self.ready = leader_id != self.node_id
        if leader_id == self.node_id:
            self.recovery_task = asyncio.create_task(self.rebuild())

    async def wait_ready(self):
        task = getattr(self, "recovery_task", None)
        if task is not None and not self.ready:
            await asyncio.shield(task)

    async def rebuild(self):
        event(self.node_id, "recovery_started")

        async def fetch(peer):
            try:
                return await self.client.snapshot(peer.endpoint)
            except grpc.aio.AioRpcError:
                return []

        snapshots = await asyncio.gather(*(fetch(p) for p in self.config.nodes if p.id != self.node_id))
        candidates = [self.job] if self.job else []
        for snapshot in snapshots:
            if snapshot:
                candidates.append(job_record(snapshot[0].job))
        if not candidates:
            self.ready = True
            return
        job = max(candidates, key=lambda j: (j.created_at, j.job_id))
        self.storage.save_job(job)
        self.job = job
        queue = LeaderQueue(job.spec)
        for result in self.storage.results(job.job_id):
            queue.accept(self.node_id, result, recovered=True)
        for snapshot in snapshots:
            for item in snapshot:
                if item.job.job_id == job.job_id and item.HasField("result"):
                    result = SegmentResult(item.result.chunk_id, item.result.prime_count,
                        list(item.result.primes) if job.spec.mode == "list" else None)
                    queue.validate(self.node_id, result, recovered=True)
                    self.storage.save_result(job.job_id, result)
                    queue.accept(self.node_id, result, recovered=True)
        self.queue = queue
        # O tempo após recuperação inclui o período de indisponibilidade.
        self.started_at = time.perf_counter() - max(0, time.time() - job.created_at)
        state = "completed" if queue.done else "failed" if job.status == "failed" else "running"
        duration = max(job.duration_sec, time.perf_counter() - self.started_at) if state == "completed" else 0
        self.storage.set_status(job.job_id, state, duration)
        self.job = replace(job, status=state, duration_sec=duration)
        self.ready = True
        event(self.node_id, "queue_rebuilt", job_id=job.job_id, recovered_chunks=len(queue.completed), total_chunks=queue.total_chunks)

    async def Heartbeat(self, request, context):
        if self.leader_id != self.node_id:
            return pb.Ack(code=pb.NOT_LEADER, leader=self.leader_message())
        try:
            self.touch(request.node_id)
        except ValueError as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        if self.ready and self.job:
            if request.job_id == self.job.job_id and request.HasField("active_chunk_id") and self.queue:
                self.queue.renew(request.node_id, request.active_chunk_id, time.monotonic(), self.config.lease_sec)
            if request.node_id != self.node_id and request.job_id != self.job.job_id:
                try:
                    await self.client.call(self.config.peer(request.node_id).endpoint, "SyncJob", job_message(self.job, self.node_id))
                except grpc.aio.AioRpcError:
                    pass
        return pb.Ack(leader=self.leader_message(), job_id=self.job.job_id if self.job else "",
                      state=self.job.status if self.job else "idle")

    async def GetSnapshot(self, request, context):
        job = self.storage.get_job(request.job_id or None)
        if job is None:
            return
        message = job_message(job, self.leader_id if self.leader_id is not None else self.node_id)
        yield pb.Snapshot(job=message, state=job.status)
        for result in self.storage.results(job.job_id):
            yield pb.Snapshot(job=message, state=job.status,
                result=result_message(job.job_id, self.node_id, result))

    async def monitor(self):
        while True:
            leader_id = self.leader_id
            if leader_id == self.node_id:
                task = getattr(self, "recovery_task", None)
                if task is not None and task.done() and not task.cancelled():
                    task.result()  # Propaga falha de integridade na recuperação.
                if self.ready and self.queue:
                    if self.active_chunk_id is not None:
                        self.queue.renew(self.node_id, self.active_chunk_id, time.monotonic(), self.config.lease_sec)
                    self.expire_leases()
            elif leader_id is not None:
                request = pb.HeartbeatRequest(node_id=self.node_id, job_id=self.job.job_id if self.job else "")
                if self.active_chunk_id is not None:
                    request.active_chunk_id = self.active_chunk_id
                try:
                    ack = await self.client.call(self.leader_endpoint, "Heartbeat", request,
                        timeout=min(2, self.config.failure_after_sec))
                    if ack.code == pb.OK:
                        self.touch(leader_id)
                        if self.job and ack.job_id == self.job.job_id and ack.state in ("running", "completed", "failed"):
                            self.storage.set_status(self.job.job_id, ack.state, self.job.duration_sec)
                            self.job = self.storage.get_job(self.job.job_id)
                except grpc.aio.AioRpcError:
                    pass
                if time.monotonic() - self.last_seen.get(leader_id, 0) >= self.config.failure_after_sec:
                    event(self.node_id, "leader_suspected", leader_id=leader_id)
                    self.election.trigger()
            await asyncio.sleep(self.config.heartbeat_sec)
