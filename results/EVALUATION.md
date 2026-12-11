# Recorded evaluation

Source: [evaluation.json](evaluation.json). 72 measured runs.

These are local synthetic-workload measurements. They validate the experiment and expose overhead; small sample sizes do not establish production p99 behavior. Worker seconds include I/O and are not CPU cycles.

| Workload | Checkpoint interval | Policy | Runs | Jobs | Mean run p95 (s) | Run p95 standard deviation (s) | Worker seconds/job | Recomputed segments |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| clean_saturated | 0 | adaptive | 6 | 24 | 1.261 | 0.006 | 0.599 | 0 |
| clean_saturated | 0 | fixed | 6 | 24 | 1.231 | 0.071 | 0.599 | 0 |
| clean_saturated | 0 | off | 6 | 24 | 1.263 | 0.005 | 0.597 | 0 |
| clean_saturated | 1 | adaptive | 2 | 8 | 1.727 | 0.103 | 0.870 | 0 |
| clean_saturated | 1 | fixed | 2 | 8 | 1.790 | 0.003 | 0.869 | 0 |
| clean_saturated | 1 | off | 2 | 8 | 1.821 | 0.039 | 0.875 | 0 |
| clean_saturated | 2 | adaptive | 2 | 8 | 1.565 | 0.011 | 0.749 | 0 |
| clean_saturated | 2 | fixed | 2 | 8 | 1.557 | 0.006 | 0.744 | 0 |
| clean_saturated | 2 | off | 2 | 8 | 1.555 | 0.002 | 0.741 | 0 |
| clean_saturated | 5 | adaptive | 2 | 8 | 1.358 | 0.002 | 0.650 | 0 |
| clean_saturated | 5 | fixed | 2 | 8 | 1.369 | 0.002 | 0.650 | 0 |
| clean_saturated | 5 | off | 2 | 8 | 1.360 | 0.002 | 0.649 | 0 |
| slow | 0 | adaptive | 6 | 24 | 1.305 | 0.018 | 0.892 | 30 |
| slow | 0 | fixed | 6 | 24 | 1.296 | 0.003 | 0.883 | 30 |
| slow | 0 | off | 6 | 24 | 5.297 | 0.004 | 1.730 | 0 |
| slow | 1 | adaptive | 2 | 8 | 1.810 | 0.033 | 1.184 | 2 |
| slow | 1 | fixed | 2 | 8 | 1.784 | 0.001 | 1.177 | 2 |
| slow | 1 | off | 2 | 8 | 5.571 | 0.003 | 2.002 | 0 |
| slow | 2 | adaptive | 2 | 8 | 1.556 | 0.000 | 1.002 | 2 |
| slow | 2 | fixed | 2 | 8 | 1.558 | 0.004 | 1.006 | 2 |
| slow | 2 | off | 2 | 8 | 5.447 | 0.003 | 1.886 | 0 |
| slow | 5 | adaptive | 2 | 8 | 1.390 | 0.000 | 0.956 | 10 |
| slow | 5 | fixed | 2 | 8 | 1.404 | 0.014 | 0.971 | 10 |
| slow | 5 | off | 2 | 8 | 5.352 | 0.003 | 1.782 | 0 |

## How to interpret the numbers

Checkpointing adds manifest uploads, validation reads, and database commits. On short segments this overhead can exceed the work saved. Speculation trades overlapping work for a faster result when capacity is idle. Under a burst, fresh jobs take priority, so speculation may wait for capacity.

The slow-worker workload deliberately delays execution while heartbeats continue. The kill workload interrupts a worker after a fixed segment boundary. Low-load arrivals are closed-loop (the next job arrives after completion); burst arrivals are submitted together. These are deterministic test traces, not a model of every production queue.

Each JSON run includes raw job samples, queue wait, checkpoint publication time/bytes, recomputed work, and reclaim delay. Newer runs also include cancellation delay. Re-run with larger job counts and repeated traces on an otherwise idle host before drawing a scheduling recommendation.
