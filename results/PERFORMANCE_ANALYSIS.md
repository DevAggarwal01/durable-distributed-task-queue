# Performance analysis: what the evidence actually establishes

Analysis date: December 8, 2026. Sources: [repeated evaluation](evaluation.json), [smoke matrix](smoke.json), and the benchmark and implementation linked below. No new workload experiments were run for this analysis; it reanalyzes the saved measurements.

## Bottom line

We have substantial correctness testing and a useful **preliminary performance experiment**, but not yet a rigorous performance characterization suitable for production claims.

The strongest observed result is that starting a healthy copy helps a deliberately slowed job. Checkpoints also reduce repeated segment work. However, for these very short synthetic segments, checkpointing costs more elapsed time than it saves. The data does not establish that the adaptive scheduler beats the simpler fixed rule, that the system sustains high load, or that it has good production p99 latency.

This is a worthwhile project result, not a reason to hide the numbers: the implementation exposes a real trade-off between recovery efficiency and coordination/storage overhead. The next research question is **when that trade-off becomes favorable**, not whether checkpoints are universally faster.

## 1. What was tested

Correctness asks “do we preserve the right result when things fail?” Performance asks “how much time and resources does that cost, under which conditions?” Passing the first does not answer the second.

The [implementation status](../docs/IMPLEMENTATION_STATUS.md) records 30 C++ tests, eight acceptance scenarios, real PostgreSQL/MinIO recovery checks, and sanitizer runs. That supports the stated recovery behavior within the local deployment's assumptions. It is not a throughput or latency study, nor a guarantee against every failure.

The performance datasets contain:

| Dataset | Runs | Jobs/run | Total jobs | Coverage |
|---|---:|---:|---:|---|
| Repeated evaluation | 72 | 4 | 288 | Clean burst and slow-worker burst; checkpoint intervals 0, 1, 2, 5; off/fixed/adaptive speculation |
| Smoke matrix | 20 | 4 | 80 | Clean sequential arrivals, clean burst, worker kill, slow worker, mixed kill/slow; intervals 0 and 2; off/fixed speculation |

These are 368 completed measured jobs, **not 368 repetitions of any one comparison**. In the repeated evaluation, each enabled checkpoint interval/policy/workload has only two runs (eight jobs). The interval-zero baseline is rerun for each requested interval, so it has six runs (24 jobs). Each smoke configuration has just one run.

The [benchmark](../tools/benchmark.py) and [cluster harness](../tests/scenarios.py) use two local servers and normally three workers, sharing local PostgreSQL and MinIO. Each job has 12 synthetic segments with a nominal 40 ms duration. The handler produces tiny SHA-256 text objects and mostly sleeps; it does not simulate video encoding's CPU or storage volume. For slow jobs, the first four segments are normal and subsequent segments take a nominal 600 ms (15 times longer). Kills happen at the explicit fourth-segment boundary.

The local dev build is Debug, and the recorded evaluation was collected with that build route. The JSON does not record an immutable binary identity, compiler flags, dependency versions, or hardware inventory. The two files were collected at different points during development and must not be pooled as timing replicates of one frozen release. Their exact build equivalence cannot be audited from the JSON alone.

Test scheduling is accelerated: a 2-second lease, 100 ms heartbeats, 250 ms stall threshold, and 100 ms minimum runtime. These are not the deployment defaults. “Clean saturated” is the harness's name for a four-job burst, **not evidence of sustained saturation**. Sequential clean arrivals wait for each job to finish before submitting the next; that suppresses queue buildup by construction.

## 2. Read the metrics correctly

### The recorded p95/p99 are not credible tail estimates

A p99 is intended to describe the latency below which roughly 99% of jobs finish. Four jobs cannot meaningfully characterize that tail.

The percentile function rounds an index into sorted samples. With four samples, both p95 and p99 select the fourth, slowest job. I checked all 92 saved runs: **every reported p95 and p99 equals that run's maximum raw job latency**. The reported p50 selects the third job, rather than the midpoint of the middle two.

Accordingly, the tables below use **mean run maximum**: take the slowest of four jobs in each run, then average those maxima across matching runs. This is neither a population p95 nor the maximum across all runs. The standard deviations in the old report describe variation among these run maxima, not confidence in a production percentile. One-run standard deviation is undefined, even though the old generator displays zero.

### Cost metrics have narrower meanings than their names suggest

| Metric | What it actually measures | What it does not establish |
|---|---|---|
| Job latency | Database job creation to terminal update; includes queue wait and recovery | Pure handler execution time |
| Worker seconds/job | Sum of logged attempt wall durations divided by finished jobs | CPU time, utilization, energy, or cloud cost |
| Recomputed segments/job | Reported completed segment work beyond the 12 useful segments/job | Partial abandoned work, bytes processed, or CPU cycles saved |
| Throughput | Four completions divided by the short experiment duration | Sustainable capacity under a continuous arrival stream |
| Checkpoint bytes | Sum of recorded checkpoint **manifest** sizes | Segment payloads, validation downloads, total network traffic, or retained storage |
| Checkpoint publication time | Segment log to checkpoint log; includes segment heartbeat, manifest upload, validation and commit | Segment upload time or a clean breakdown of storage versus database cost |
| Expiry-to-reclaim | Next primary creation minus expired lease deadline | Full worker-death-to-recovery delay |

Worker duration falls back to the last segment event when an attempt has no terminal log; killed attempts can therefore omit partial trailing work. Cancellation samples include only losers with a terminal event captured during the observation window. Missing events must not be interpreted as zero cost or instant cancellation.

Recomputed work must be normalized: comparing the old report's total of 30 baseline segments against 2 checkpointed segments would be misleading because those configurations processed 24 and 8 jobs respectively. The correct comparison is **1.25 versus 0.25 segments/job**, an 80% reduction, not 93%.

## 3. Findings from the repeated evaluation

All numbers in this section come from `evaluation.json`; times are seconds. Interval 0 disables checkpoints. Speculation means launching another attempt while the first remains alive; fixed uses a stall threshold, while adaptive estimates whether the replacement could finish sooner.

### A. Checkpoints impose a measurable clean-workload cost

Hold speculation off and compare checkpoint intervals:

| Interval | Runs / jobs | Mean run maximum | Change vs no checkpoints | Worker wall seconds/job |
|---|---:|---:|---:|---:|
| 0 | 6 / 24 | 1.263 | baseline | 0.597 |
| 1 | 2 / 8 | 1.821 | +44.2% | 0.875 |
| 2 | 2 / 8 | 1.555 | +23.1% | 0.741 |
| 5 | 2 / 8 | 1.360 | +7.7% | 0.649 |

More frequent durable progress costs more here. Worker wall time rises approximately 46.5%, 24.0%, and 8.6%, respectively. The direction is consistent with the extra publication operations, but two enabled-checkpoint runs are insufficient for precise general effect estimates.

### B. Speculation helps this deliberately slow workload

Disable checkpoints and compare policies on the slow-worker burst:

| Policy | Runs / jobs | Mean run maximum | Worker wall seconds/job | Recomputed segments/job |
|---|---:|---:|---:|---:|
| Off | 6 / 24 | 5.297 | 1.730 | 0 |
| Fixed | 6 / 24 | 1.296 | 0.883 | 1.25 |
| Adaptive | 6 / 24 | 1.305 | 0.892 | 1.25 |

Fixed speculation lowers the observed mean run maximum by **75.5%** and occupied worker wall time/job by **49.0%**, while doing extra segment work. These are descriptive differences on this trace, not confidence-bounded estimates for other workloads.

Why can duplicated work occupy less total worker time? A healthy copy finishes quickly and the slow original stops, avoiding seconds of deliberately injected waiting. That does **not** demonstrate better CPU efficiency: the injected slowdown is sleep, and CPU usage was not measured. Spare healthy capacity is essential to this result.

### C. Checkpoints save repeated work, but not total time on this workload

Hold fixed speculation on and vary the checkpoint interval in the same slow-worker workload:

| Interval | Runs / jobs | Mean run maximum | Change vs interval 0 | Worker wall seconds/job | Recomputed segments/job |
|---|---:|---:|---:|---:|---:|
| 0 | 6 / 24 | 1.296 | baseline | 0.883 | 1.25 |
| 1 | 2 / 8 | 1.784 | +37.6% | 1.177 | 0.25 |
| 2 | 2 / 8 | 1.558 | +20.2% | 1.006 | 0.25 |
| 5 | 2 / 8 | 1.404 | +8.3% | 0.971 | 1.25 |

Intervals 1 and 2 reduce repeated completed segments by **80%**, but increase occupied worker wall time/job by **33.4% and 14.0%** respectively. Interval 5 does not save repeated work here: slowdown begins after segment 4, before a five-segment checkpoint is available at that boundary.

Thus the core hypothesis has only partial support: checkpoint reuse works, but checkpoint-assisted speculation is **not faster than restart-from-zero speculation in these measurements**. It could become worthwhile for expensive segments or a different failure distribution; that is a hypothesis still to test, not an established result.

### D. Adaptive scheduling has not demonstrated an advantage

On slow jobs, fixed versus adaptive mean run maxima are 1.296 versus 1.305 without checkpoints, and 1.558 versus 1.556 at interval 2. The latter difference is about 1.4 ms, with just two runs per checkpointed policy. It is not convincing evidence of an improvement.

There is also an experimental confound: reference duration samples persist in the shared database across runs. The adaptive policy falls back to the fixed rule until enough samples exist. The JSON does not export per-run sample counts, fallback decisions, or prediction errors. Successful primary attempts supply samples even when they experienced slowdown, and different checkpoint settings share handler/size buckets. Consequently, the dataset cannot cleanly separate trained adaptive behavior from fallback or accumulated training history.

The deliberately large, sudden slowdown is also easy for a fixed stall threshold to detect. More challenging traces are needed to justify the extra policy complexity: gradual slowdown, heterogeneous job sizes, healthy long segments, temporary pauses that recover, and sustained backlog.

## 4. Recovery and cancellation: useful but limited evidence

The smoke matrix supplies one observation per configuration, not a replicated recovery study:

| Worker-kill configuration | Job maximum (s) | Recomputed segments/job |
|---|---:|---:|
| No checkpoint, no speculation | 5.480 | 1.00 |
| Interval 2, no speculation | 5.362 | 0.00 |
| No checkpoint, fixed speculation | 1.691 | 1.00 |
| Interval 2, fixed speculation | 1.950 | 0.00 |

Checkpointing eliminates the four lost completed segments in this boundary-aligned crash. It does not eliminate failure detection or dispatch delay. The four recorded no-speculation kill/mixed expiry-to-reclaim observations range from **2.126 to 2.679 seconds after lease expiry**; death-to-expiry adds further time. Checkpoint recovery efficiency and fast failure detection are separate concerns.

Across the repeated evaluation, the 12 recorded fixed-policy loser cancellation delays average 28.9 ms, with maximum 103.1 ms; the 12 adaptive observations average 27.2 ms, maximum 88.9 ms. These are encouraging local observations under 100 ms heartbeats, not a cancellation service-level guarantee. Observation-window censoring and unlogged partial work limit cost accounting.

The benchmark asserts job success, but does not itself invoke every artifact-integrity and database-invariant check for every measured run. Separate correctness scenarios do those deeper checks. A rigorous combined evaluation should verify output and invariants after every performance trial, outside its timed section.

## 5. Architecture-level explanation and scaling risk

The [worker](../src/worker.cpp) uploads segments, sends a progress heartbeat, and periodically uploads a manifest before requesting checkpoint publication. The [artifact validator](../src/artifacts.cpp) downloads and checks every segment in the submitted prefix, including inherited segments. Completion validates the complete prefix again.

That is a straightforward integrity-first design, but it repeats reads. For a clean job with `n` segments and checkpoint interval `k`, checkpoint validation visits approximately:

`k + 2k + 3k + ... + floor(n/k)*k`

For fixed `k`, this grows roughly with `n²/k`, plus final validation and manifest reads. For 12 segments, intervals 1, 2, and 5 cause 78, 42, and 15 checkpoint segment validations respectively, before another 12 at completion. This is a code-derived operation count for the simple no-retry case, not a measured traffic profile. Bytes depend on segment sizes.

Recorded checkpoint publication events average approximately 25.6–28.0 ms across the repeated evaluation's interval groups. Against a nominal 40 ms synthetic segment, that is a substantial additional cost. These event measurements include multiple operations and exclude segment upload; they cannot tell us which component accounts for each millisecond. Full-prefix verification is a plausible source of increasing overhead, but a profiler and request/byte counters are needed to attribute the measured slowdown.

For real video-sized segments this repeated-download design deserves particular attention. Do not remove integrity checks merely to improve benchmark numbers. A future optimization could validate newly appended immutable references and reuse previously committed verification, but it needs a careful trust model and correctness tests before implementation.

## 6. Why this is not yet a rigorous performance study

- **Small independent sample counts.** Most comparisons have only two runs; smoke cases have one. Jobs sharing a run also share workers and storage, so they are not independent replications of the whole experiment. No confidence intervals or precision targets were recorded.
- **Fixed experiment order and accumulating state.** Runs are sequential rather than randomized; storage/database state and adaptive training accumulate. These effects can be confused with policy effects. A unique queue name isolates job selection, not the whole environment.
- **Limited workload realism.** One segment count, one short duration, tiny payloads, sleep-based slowdown, and one fault boundary. FFmpeg correctness coverage is not an FFmpeg performance study.
- **No sustained-load characterization.** Four jobs and three workers do not establish capacity, fairness, overload behavior, or whether fresh-job priority suppresses speculation under continuing arrivals.
- **Incomplete resource accounting.** No CPU time, memory profile, database contention, storage request counts, complete bytes transferred, or resource throttling measurements. Manifest bytes are not total checkpoint cost.
- **Incomplete provenance and decision logging.** No immutable build identity or host/environment record in each result; no per-run adaptive training/fallback record. Raw logs are referenced through temporary-directory paths, not archived with the data.
- **Local failure scope only.** Shared-host services and accelerated thresholds do not establish behavior across real network latency, partitions, independent host failures, or replicated storage.

Small observed run-to-run variation does not resolve these issues: repeating a narrow deterministic trace can be stable while still being unrepresentative.

## 7. Decisions and next evaluation plan

My decision is to keep the current results as a **pilot study**, retain fixed speculation as the reference policy, and describe adaptive scheduling as experimental. I would not choose a production checkpoint interval or claim adaptive superiority from these measurements. Checkpoints remain valuable for resumability; that is separate from claiming a latency win.

For a strong project, the next performance milestone should be a reproducible study with these requirements:

1. **Freeze the system under test.** Use an optimized Release build. Record source/binary hashes, compiler/options, dependency versions, hardware, OS, service settings, storage placement, and all scheduler thresholds. Archive event logs alongside raw samples. Never silently mix binaries.
2. **Control the experiment.** Use equal trial counts and matched, saved arrival/fault traces across configurations; randomize configuration order within blocks. Reset state or document warm-state preparation consistently. Train adaptive scheduling on a separate dataset, freeze that model or explicitly study online learning, and log fallback/estimates/decisions.
3. **Measure realistic costs.** Sweep segment work and payload size, then run actual FFmpeg jobs with different lengths/resolutions and segment boundaries. Measure CPU time, memory, database waits, GET/PUT counts, transferred bytes, partial discarded work, checkpoint overhead, and cancellation delay. Compare no-checkpoint/no-copy, checkpoint-only, restart-copy, and checkpoint-copy baselines.
4. **Measure load and failure effects separately.** Establish steady-state capacity without injected faults, then drive timestamped open-loop arrivals at several fractions of that capacity and near overload. Include gradual stalls, recoverable pauses, CPU quotas, storage/network degradation, worker crashes, and server restarts. Report fresh-job queue wait and whether speculation starves under backlog.
5. **Plan statistical precision.** Use a pilot to choose trial count for a declared confidence-interval width and smallest meaningful effect; start with at least 20 independent trials per principal comparison, then reassess precision. That is a starting budget, not a guarantee. Use run-level/block-level uncertainty estimates that respect shared conditions. Tail claims require enough actual tail observations and quantile uncertainty; merely exceeding 1,000 jobs does not automatically make p99 reliable.
6. **Define success before comparing results.** For example: checkpoint reuse must pass integrity checks, save measured repeated compute, and improve slow-job latency without an unacceptable increase in clean-job latency, total resource cost, or fresh-job queue wait. Choose and state those numerical budgets for the intended workload before evaluating the final test set. Verify invariants and outputs after every trial.

The final report should show latency distributions, uncertainty on configuration differences, throughput/queue wait versus offered load, and the break-even curve where the saved recomputation exceeds checkpoint overhead. If checkpoint-assisted speculation still loses, that remains a valid, defensible conclusion with an explanation of why.

## Reproduce this analysis

From the repository root, run:

```sh
python3 tools/analyze_performance.py
```

This uses only the Python standard library and saved JSON; it starts no services and reruns no workloads. It checks sample counts and the four-job percentile issue, then writes [normalized configuration summaries](performance_summary.csv). A blank standard deviation means only one run was available. Percentage changes above use unrounded group means, not the displayed three-decimal values. No confidence intervals are claimed from this pilot.
