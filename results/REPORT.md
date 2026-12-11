# Recorded evaluation

Source: [smoke.json](smoke.json). 20 measured runs.

These are local synthetic-workload measurements. They validate the experiment and expose overhead; small sample sizes do not establish production p99 behavior. Worker seconds include I/O and are not CPU cycles.

| Workload | Checkpoint interval | Policy | Runs | Jobs | Mean run p95 (s) | Run p95 standard deviation (s) | Worker seconds/job | Recomputed segments |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| clean_low | 0 | fixed | 1 | 4 | 0.817 | 0.000 | 0.566 | 0 |
| clean_low | 0 | off | 1 | 4 | 0.899 | 0.000 | 0.593 | 0 |
| clean_low | 2 | fixed | 1 | 4 | 1.008 | 0.000 | 0.759 | 0 |
| clean_low | 2 | off | 1 | 4 | 0.917 | 0.000 | 0.667 | 0 |
| clean_saturated | 0 | fixed | 1 | 4 | 1.241 | 0.000 | 0.582 | 0 |
| clean_saturated | 0 | off | 1 | 4 | 1.216 | 0.000 | 0.568 | 0 |
| clean_saturated | 2 | fixed | 1 | 4 | 1.584 | 0.000 | 0.753 | 0 |
| clean_saturated | 2 | off | 1 | 4 | 1.441 | 0.000 | 0.685 | 0 |
| kill | 0 | fixed | 1 | 4 | 1.691 | 0.000 | 0.628 | 4 |
| kill | 0 | off | 1 | 4 | 5.480 | 0.000 | 0.612 | 4 |
| kill | 2 | fixed | 1 | 4 | 1.950 | 0.000 | 0.754 | 0 |
| kill | 2 | off | 1 | 4 | 5.362 | 0.000 | 0.664 | 0 |
| mixed | 0 | fixed | 1 | 4 | 1.690 | 0.000 | 0.938 | 9 |
| mixed | 0 | off | 1 | 4 | 5.709 | 0.000 | 1.754 | 4 |
| mixed | 2 | fixed | 1 | 4 | 2.102 | 0.000 | 1.043 | 1 |
| mixed | 2 | off | 1 | 4 | 5.785 | 0.000 | 1.892 | 0 |
| slow | 0 | fixed | 1 | 4 | 1.261 | 0.000 | 0.845 | 5 |
| slow | 0 | off | 1 | 4 | 5.278 | 0.000 | 1.709 | 0 |
| slow | 2 | fixed | 1 | 4 | 1.566 | 0.000 | 1.011 | 1 |
| slow | 2 | off | 1 | 4 | 5.413 | 0.000 | 1.823 | 0 |

## How to interpret the numbers

Checkpointing adds manifest uploads, validation reads, and database commits. On short segments this overhead can exceed the work saved. Speculation trades overlapping work for a faster result when capacity is idle. Under a burst, fresh jobs take priority, so speculation may wait for capacity.

The slow-worker workload deliberately delays execution while heartbeats continue. The kill workload interrupts a worker after a fixed segment boundary. Low-load arrivals are closed-loop (the next job arrives after completion); burst arrivals are submitted together. These are deterministic test traces, not a model of every production queue.

Each JSON run includes raw job samples, queue wait, checkpoint publication time/bytes, recomputed work, and reclaim delay. Newer runs also include cancellation delay. Re-run with larger job counts and repeated traces on an otherwise idle host before drawing a scheduling recommendation.
