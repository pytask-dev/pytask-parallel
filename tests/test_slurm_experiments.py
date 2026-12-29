from __future__ import annotations

from experiments.slurm_advanced import run_benchmarks


def test_simulated_advanced_benchmarks_are_reproducible():
    result = run_benchmarks(tasks=8, array_size=4, workers=2)
    by_mode = {item["mode"]: item for item in result["results"]}
    assert by_mode["per_task"]["submissions"] == 8
    assert by_mode["array_batched"]["submissions"] == 2
    assert by_mode["array_batched"]["tasks"] == 8
    assert by_mode["persistent_simulated"]["allocation_submissions"] == 2
    assert by_mode["persistent_simulated"]["allocations_created"] == 2
    assert by_mode["throttle_simulated_clock"]["submission_window_seconds"] == 10.0
    assert all(item.get("total_seconds", 0) >= 0 for item in result["results"])
