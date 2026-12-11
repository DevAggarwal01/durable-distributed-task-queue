"""Normalize saved benchmark results; no services or third-party packages required."""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
import statistics


def summarize(path):
    groups = defaultdict(list)
    data = json.loads(path.read_text())
    for run in data["runs"]:
        samples = run["raw_samples"]
        if len(samples) != run["sample_count"] or not samples:
            raise ValueError(f"Invalid sample count in {path}")
        maximum = max(float(sample["latency"]) for sample in samples)
        # The existing nearest-index percentile estimator selects the maximum at n=4.
        if len(samples) == 4 and not (
            run["p95_seconds"] == run["p99_seconds"] == maximum
        ):
            raise ValueError(f"Unexpected four-sample percentile in {path}")
        groups[run["workload"], run["checkpoint_interval"], run["policy"]].append(run)
    for (workload, interval, policy), runs in sorted(groups.items()):
        jobs = sum(run["sample_count"] for run in runs)
        maxima = [max(float(s["latency"]) for s in r["raw_samples"]) for r in runs]
        yield {
            "source": path.name,
            "workload": workload,
            "checkpoint_interval": interval,
            "policy": policy,
            "runs": len(runs),
            "jobs": jobs,
            "mean_run_max_seconds": statistics.mean(maxima),
            "sd_run_max_seconds": statistics.stdev(maxima) if len(maxima) > 1 else "",
            "worker_wall_seconds_per_job": sum(
                r["worker_seconds_per_job"] * r["sample_count"] for r in runs
            ) / jobs,
            "recomputed_segments_per_job": sum(r["segments_recomputed"] for r in runs) / jobs,
            "mean_burst_jobs_per_second": statistics.mean(
                r["throughput_per_second"] for r in runs
            ),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", nargs="+", type=Path,
                        default=[Path("results/evaluation.json"), Path("results/smoke.json")])
    parser.add_argument("--output", type=Path, default=Path("results/performance_summary.csv"))
    args = parser.parse_args()
    rows = [row for path in args.inputs for row in summarize(path)]
    if not rows:
        parser.error("No measured runs found")
    with args.output.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} configuration summaries to {args.output}")


if __name__ == "__main__":
    main()
