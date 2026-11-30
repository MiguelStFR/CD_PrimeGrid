import csv
from types import SimpleNamespace

import pytest

from primegrid.benchmark import benchmark


def arguments(tmp_path, **updates):
    values = dict(start=1, end=10_000, chunk_size=1000, runs=3, timeout=60,
        csv=tmp_path / "metrics.csv", node=None, hardware=None)
    values.update(updates)
    return SimpleNamespace(**values)


@pytest.mark.parametrize("updates", [{"runs": 2}, {"chunk_size": 0}, {"timeout": 0},
    {"timeout": float("nan")}, {"node": ["localhost:50051"], "hardware": "CPU"}])
async def test_invalid_benchmark_parameters(tmp_path, updates):
    with pytest.raises(ValueError):
        await benchmark(arguments(tmp_path, **updates))


async def test_local_benchmark_three_runs_each_scenario(tmp_path):
    args = arguments(tmp_path)
    summary = await benchmark(args)
    assert summary["measurements"] == 12
    with args.csv.open(newline="", encoding="utf-8") as source:
        rows = list(csv.DictReader(source))
    assert len(rows) == 12
    for row in rows:
        assert int(row["prime_count"]) == 1229
        assert int(row["completed_chunks"]) == 10
        assert float(row["duration_sec"]) > 0
        assert row["environment"] == "local_single_host"
        assert row["hardware"]
    baseline = {row["run"]: float(row["duration_sec"]) for row in rows if row["scenario"] == "sequential"}
    for workers in (1, 2, 3):
        distributed = [row for row in rows if row["server_processes"] != "0" and int(row["compute_nodes"]) == workers]
        assert len(distributed) == 3
        for row in distributed:
            assert float(row["speedup"]) == pytest.approx(baseline[row["run"]] / float(row["duration_sec"]))
            assert int(row["server_processes"]) == max(2, workers)
            assert int(row["failure_events"]) == 0
