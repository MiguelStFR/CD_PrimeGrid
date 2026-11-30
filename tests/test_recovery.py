import asyncio
import json
import sqlite3

import pytest

from primegrid.leader import LeaderQueue
from primegrid.models import JobSpec, SegmentResult
from primegrid.proto import primegrid_pb2 as pb
from primegrid.rpc import call_leader
from primegrid.sieve import count_range
from test_integration import Cluster, wait_until


def test_lease_renewal_expiry_and_late_result():
    queue = LeaderQueue(JobSpec(1, 20, 10))
    queue.request(1, 0, 3)
    queue.renew(1, 0, 2, 3)
    assert queue.expire(4) == []
    assert queue.expire(5) == [0]
    assert queue.request(2, 5, 3).chunk_id == 0
    assert queue.accept(1, SegmentResult(0, 4), recovered=True)
    assert not queue.assigned
    assert not queue.accept(2, SegmentResult(0, 4), recovered=True)
    assert queue.prime_count == 4


def test_rebuild_skips_only_completed_chunks():
    queue = LeaderQueue(JobSpec(1, 30, 10))
    queue.accept(1, SegmentResult(1, 4), recovered=True)
    assert queue.request(1).chunk_id == 0
    assert queue.request(2).chunk_id == 2
    assert queue.request(3) is None


def events(cluster, node_id):
    path = cluster.path / f"node_{node_id}.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines() if line.startswith("{")]


@pytest.mark.parametrize("victim", [1, 2])
async def test_crash_during_task_then_completion(tmp_path, victim):
    cluster = Cluster(tmp_path, timing={"heartbeat_sec": 0.25, "failure_after_sec": 3, "lease_sec": 2.5})
    try:
        processes = {i: cluster.start(i) for i in (1, 2)}
        await cluster.ready(2, 2)
        started = await call_leader(cluster.client, cluster.endpoints[0], "StartJob",
            pb.StartRequest(start=1, end=10_000_000, chunk_size=100_000, mode="count"))

        async def started_work():
            return any(e["event"] == "chunk_started" and e.get("job_id") == started.job_id for e in events(cluster, victim))
        await wait_until(started_work)
        if victim == 2:
            async def worker_has_result():
                return any(e["event"] == "result_persisted" for e in events(cluster, 1))
            await wait_until(worker_has_result)
        await cluster.kill(processes[victim])
        survivor = 2 if victim == 1 else 1

        async def completed():
            result = await call_leader(cluster.client, cluster.endpoints[survivor - 1], "GetResult", pb.Empty())
            return result if result.state == "completed" else None
        result = await wait_until(completed, timeout=50)
        assert result.job_id == started.job_id
        assert result.prime_count == count_range(1, 10_000_000, 100_000) == 664_579
        assert result.completed_chunks == result.total_chunks == 100
        name = "lease_expired" if victim == 1 else "queue_rebuilt"
        assert any(e["event"] == name for e in events(cluster, survivor))
        if victim == 2:
            assert any(e["event"] == "leader_suspected" for e in events(cluster, 1))
            assert any(e["event"] == "queue_rebuilt" and e.get("recovered_chunks", 0) > 0 for e in events(cluster, 1))
    finally:
        await cluster.close()


async def test_worker_restart_replays_durable_results(tmp_path):
    cluster = Cluster(tmp_path, timing={"heartbeat_sec": 0.25, "failure_after_sec": 3, "lease_sec": 2.5})
    try:
        worker = cluster.start(1)
        cluster.start(2)
        await cluster.ready(2, 2)
        started = await call_leader(cluster.client, cluster.endpoints[0], "StartJob",
            pb.StartRequest(start=1, end=5_000_000, chunk_size=50_000, mode="count"))

        async def persisted():
            return any(e["event"] == "result_persisted" for e in events(cluster, 1))
        await wait_until(persisted)
        await cluster.kill(worker)
        # Simula resultado persistido cujo ACK não chegou antes da queda.
        with sqlite3.connect(cluster.data / "node_1.sqlite3") as db:
            durable = db.execute("SELECT chunk_id, prime_count FROM results WHERE job_id = ?", (started.job_id,)).fetchall()
            assert durable
            db.execute("DELETE FROM deliveries")
        cluster.start(1)
        result = await cluster.completed()
        assert result.prime_count == count_range(1, 5_000_000, 50_000)

        async def confirmed():
            with sqlite3.connect(cluster.data / "node_1.sqlite3") as db:
                return db.execute("SELECT COUNT(*) FROM deliveries WHERE job_id = ? AND leader_id = 2", (started.job_id,)).fetchone()[0] >= len(durable)
        await wait_until(confirmed)
        assert any(e["event"] == "result_accepted" and e.get("duplicate") for e in events(cluster, 2))
    finally:
        await cluster.close()
