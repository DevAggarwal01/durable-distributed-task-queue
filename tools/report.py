"""Summarize recorded measurements; preserve small-sample caveats."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import statistics

parser=argparse.ArgumentParser();parser.add_argument("--input",default="results/smoke.json");parser.add_argument("--output",default="results/REPORT.md")
args=parser.parse_args();data=json.loads(Path(args.input).read_text());groups=defaultdict(list)
for row in data["runs"]:groups[(row["workload"],row["checkpoint_interval"],row["policy"])].append(row)
lines=["# Recorded evaluation", "",f"Source: [{Path(args.input).name}]({Path(args.input).name}). {len(data['runs'])} measured runs.", "",
       "These are local synthetic-workload measurements. They validate the experiment and expose overhead; small sample sizes do not establish production p99 behavior. Worker seconds include I/O and are not CPU cycles.","",
       "| Workload | Checkpoint interval | Policy | Runs | Jobs | Mean run p95 (s) | Run p95 standard deviation (s) | Worker seconds/job | Recomputed segments |",
       "|---|---:|---|---:|---:|---:|---:|---:|---:|"]
for (workload,interval,policy),rows in sorted(groups.items()):
    p95=[r["p95_seconds"] for r in rows];count=sum(r["sample_count"] for r in rows)
    cost=sum(r["worker_seconds_per_job"]*r["sample_count"] for r in rows)/count
    lines.append(f"| {workload} | {interval} | {policy} | {len(rows)} | {count} | {statistics.mean(p95):.3f} | {statistics.stdev(p95) if len(p95)>1 else 0:.3f} | {cost:.3f} | {sum(r['segments_recomputed'] for r in rows)} |")
lines += ["", "## How to interpret the numbers", "",
          "Checkpointing adds manifest uploads, validation reads, and database commits. On short segments this overhead can exceed the work saved. Speculation trades overlapping work for a faster result when capacity is idle. Under a burst, fresh jobs take priority, so speculation may wait for capacity.", "",
          "The slow-worker workload deliberately delays execution while heartbeats continue. The kill workload interrupts a worker after a fixed segment boundary. Low-load arrivals are closed-loop (the next job arrives after completion); burst arrivals are submitted together. These are deterministic test traces, not a model of every production queue.", "",
          "Each JSON run includes raw job samples, queue wait, checkpoint publication time/bytes, recomputed work, and reclaim delay. Newer runs also include cancellation delay. Re-run with larger job counts and repeated traces on an otherwise idle host before drawing a scheduling recommendation.", ""]
Path(args.output).write_text("\n".join(lines))
print(f"Wrote {args.output}")
