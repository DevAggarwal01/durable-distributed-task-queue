# Durable Distributed Task Queue — Project Summary

Status as of December 8, 2026: the five planned feature milestones are implemented for a local Linux AMD64 research/demo deployment. Correctness has substantial recorded test coverage. Performance evaluation is a pilot study, not a production capacity or tail-latency guarantee.

## 1. Context and introduction

A task queue accepts jobs and assigns them to workers that have capacity. It lets the application submitting work move on while expensive processing happens in the background.

The difficult part is not handing out work when everything works. It is deciding what to do when a worker crashes, a server restarts, a response disappears, or a worker stays alive but becomes very slow. Retrying can duplicate work; not retrying can leave a job unfinished. An old worker can also return after a replacement has already succeeded.

This project builds a C++ task queue that makes those situations explicit. It stores job state durably, grants workers temporary execution permission, saves reusable progress, and safely chooses one published result when attempts compete.

The original goal was a strong systems project with an understandable architecture, realistic failure handling, and evidence-backed evaluation—not just an in-memory queue with a network API. The distinctive research question is:

> Can a replacement for a slow worker start from a durable checkpoint, reducing duplicated computation without sacrificing the latency benefit of speculative execution?

The demonstration workload is segmented video encoding with FFmpeg. A deterministic synthetic handler makes failures and scheduling experiments repeatable. The recorded performance study uses the synthetic handler, not video encoding.

## 2. Essential concepts

| Term | Meaning in this project |
|---|---|
| Job | A submitted unit of work, including its fixed processing configuration. |
| Attempt | One execution of that job by a worker. A job can have several attempts. |
| Lease | Time-limited permission to execute and publish progress or a result. |
| Heartbeat | A worker's periodic lease renewal and progress report. |
| Checkpoint | A committed record of a reusable, completed prefix of the job. |
| Manifest | An ordered list of immutable output objects, used for checkpoints and final results. |
| Retry | A new attempt after a failed or expired execution round. |
| Speculation | Starting a second attempt while the original is alive but appears slow. |
| Fencing | Rejecting an expired or superseded attempt's updates, even if its worker is still running. |
| Idempotency | Recognizing a repeated request so it does not create another logical operation. |

Progress and checkpoints are different: a heartbeat may say “six segments finished,” while the latest committed checkpoint contains only four. A replacement can safely reuse those four, not the uncommitted progress.

## 3. Scope and guarantees: is it durable?

Yes, within an **intact-storage, process-crash failure model**. Accepted jobs and committed checkpoints are stored outside the application processes in PostgreSQL and MinIO. Restarting a worker or queue server does not erase them. Recorded recovery checks also restart the storage services using their existing data.

The guarantees are deliberately narrower than “nothing can ever be lost”:

- An enqueue accepted after database commit survives application restarts.
- A retry uses the best committed checkpoint selected when that attempt is claimed.
- Duplicate execution is allowed, but at most one result becomes visible through the job record.
- Expired and superseded attempts cannot overwrite the winner.
- Supported repeated mutations return their recorded outcome rather than applying the same logical change twice.
- Expired attempts become eligible for recovery; retry limits and hard runtime limits bound execution attempts.

The model is **at-least-once execution with effectively-once result publication**, not exactly-once execution. For example, a handler that sends an email and crashes could send it again on retry. The supplied handlers instead write immutable objects and publish a single winning reference.

PostgreSQL and MinIO are single instances. Two queue servers do not make these storage dependencies highly available. Permanent volume loss, host loss, storage corruption, and multi-region recovery are outside the current guarantee. Storage or network outages can stop progress; safety does not imply continued availability.

## 4. Plan and delivered milestones

| Milestone | Delivered scope |
|---|---|
| Durable queue core | Database migrations, gRPC API, concurrent claims, leases, heartbeats, retry rounds, expiry reaping, request replay, and CLI. |
| Durable checkpoints | Immutable versioned objects, SHA-256 checks, full-prefix manifests, pinned resume, synthetic and FFmpeg handlers. |
| Fixed speculation | Slow-progress detection, one copy per round, global capacity limits, transactional winner selection, and loser cancellation. |
| Adaptive scheduling | Progress-rate estimates, reference duration samples, minimum-sample fallback, and a projected-savings rule. |
| Evaluation and operations | Metrics, monitoring configuration, structured logs, fault scenarios, storage recovery checks, cleanup, demo scripts, benchmark matrix, raw results, and analysis tools. |

“Delivered” means those mechanisms exist and have the verification described below. It does not mean the deployment is production-ready or that every proposed performance benefit has been demonstrated.

## 5. Architecture and responsibilities

```text
Producer / CLI ──gRPC──► Queue servers A and B ◄──gRPC── Workers
                                │                         │
                         SQL transactions                 │
                                ▼                         │
                           PostgreSQL                     │
                                                          │
Queue servers ──validate objects──► MinIO ◄──upload/read────┘
```

PostgreSQL owns coordination; MinIO owns object contents. Workers execute the handlers. Queue servers expose the API and perform authoritative state transitions through the database.

### PostgreSQL: one source of truth

The database records jobs, attempts, lease deadlines, retry rounds, checkpoint history, the current best checkpoint, speculation slots, duration samples, and the visible winning result. Transactions and row locks serialize conflicting changes. Claims use locking that allows concurrent consumers to skip already-locked work.

Database time decides whether a lease is valid. Workers cannot make their own leases valid by reporting a favorable clock. The job's runtime cap is saved at enqueue so retries do not inherit inconsistent limits from different servers.

This central authority avoids implementing a separate consensus protocol among queue servers. The trade-off is that database availability and coordination throughput remain critical dependencies.

### Queue servers: stateless application replicas

Both C++ servers can handle requests and reap expired attempts. Neither holds authoritative job state only in memory. The API supports enqueue, claim, heartbeat, checkpoint publication, completion, failure reporting, and job lookup.

Supported replay paths consult committed database records before retrieving artifacts, so an already-accepted enqueue, checkpoint, or completion can return its recorded outcome during an object-store outage. Claim retries are intentionally not treated as a generally safe replay operation.

### MinIO: immutable processing artifacts

Object storage holds inputs, output segments, checkpoint manifests, and final manifests. References pin the object key, version ID, SHA-256 digest, and size. Conditional writes and versioned references prevent an output name from silently referring to different content.

The publication order is important:

1. Upload the immutable objects.
2. Validate the manifest and its referenced contents.
3. Commit the checkpoint or winning-result reference in PostgreSQL.

There is no cross-store transaction pretending to atomically update PostgreSQL and MinIO. If an upload succeeds but publication does not, it leaves an unreferenced object—not a visible result. Cleanup handles eligible orphans later. This assumes published object versions remain intact and are not deleted externally.

### Workers: execution separate from lease control

A worker has bounded execution slots and an independent heartbeat loop. It uploads each completed segment, reports progress, and publishes a full-prefix checkpoint at the configured interval. On replacement, it validates and inherits the pinned checkpoint and continues after that prefix.

FFmpeg runs in a subprocess group. Cancellation can terminate the whole group, escalating to a forced kill if needed, rather than letting a losing encoder continue indefinitely.

## 6. Job lifecycle and concurrency decisions

A normal lifecycle is `ready → running → succeeded`. A failed or expired round can return to ready after backoff; permanent failure or exhausted retries leads to `dead`. The implementation bounds execution to five retry rounds with backoff and jitter.

A speculative attempt competes within the current round rather than representing a later retry. The fixed policy waits for minimum runtime and stalled progress. Fresh ready work takes priority over speculative copies. Each job gets at most one speculative copy per round, subject to deployment-wide slots stored in PostgreSQL; the initial deployment has two slots.

Placement requires a different worker instance and prefers another host where available. A different worker ID on the same host is not an independent failure domain.

The adaptive policy estimates remaining time from recent progress and reference samples for similar handler/size buckets. It requires an estimated replacement to be at least 25% faster. With fewer than the configured minimum observations, it falls back to the fixed rule. This is a heuristic, not a learned model with a demonstrated accuracy guarantee.

The completion transaction selects one winner and supersedes competing attempts. Attempt identity and live-lease checks fence stale writes. Heartbeats tell losing workers to stop. Physical execution may overlap; publication remains singular.

Replay handling is specific to the operation: enqueue uses its idempotency key, checkpoints use request UUIDs, and terminal operations use attempt/operation/content fingerprints. This replaced the original idea of a general request ledger with narrower mechanisms. Repeated heartbeats can renew a still-live lease and never lower progress.

## 7. Technology stack and actual implementation choices

| Technology | Actual role and reason |
|---|---|
| C++20 | Servers, workers, CLIs, artifact handling, and application concurrency. |
| C++17 / libpqxx | Database adapter and database tests use C++17 to match Ubuntu libpqxx 7.8's exception ABI; database types stay behind a private implementation boundary. |
| PostgreSQL | Durable transactional state, coordination, leases, and winner selection. |
| MinIO / S3 API | Versioned immutable inputs, segments, and manifests. |
| gRPC / Protocol Buffers | Typed network API and serialized manifests/job specifications. |
| libcurl | S3 requests using built-in AWS Signature Version 4 signing; avoids the full AWS SDK. |
| OpenSSL | SHA-256 and cryptographic support. |
| FFmpeg | Real segmented video processing and subprocess recovery demonstration. |
| Python 3 | Scenario harness, benchmarks, reporting, and saved-result analysis—not the core queue. |
| CMake / Presets / Ninja | Build configuration and Debug, Release, and sanitizer workflows. |
| GCC / Clang | Compiler diversity and diagnostics. |
| GoogleTest / CTest | C++ unit and real-service integration tests. |
| ASan / UBSan / TSan | Memory/undefined-behavior checks; TSan validation remains unavailable on this host. |
| prometheus-cpp / Prometheus / Grafana | RPC metrics, database-backed state gauges, and monitoring configuration. |
| Docker / Compose | Packaged local topology and persistent storage volumes; configuration validated, actual container execution not verified here. |
| vcpkg manifest | Alternative dependency route with a pinned registry baseline; not the build route fully exercised here. |
| GitHub Actions / clang-format / clang-tidy | Defined CI, formatting, and static-analysis workflows; hosted CI execution not verified here. |

A small standard-library CLI and JSON event logger replace originally considered CLI/logging libraries. Exercised dependencies include libpqxx 7.8, gRPC 1.51, libcurl 8.5, and prometheus-cpp 1.0 through the Ubuntu package route. These are tested versions, not a claim about current upstream releases.

Ubuntu/PostgreSQL base images have pinned digests and the MinIO download has a pinned release/checksum. Package repositories and optional monitoring tags are still mutable, so the whole environment is not an immutable snapshot.

## 8. Workloads, constraints, and operational behavior

The synthetic handler creates deterministic hash content and uses configured segment delays. It is useful for exact crash boundaries and reproducible logical work, but is not representative of CPU-heavy encoding.

The FFmpeg handler produces independently decodable MPEG-TS segments using single-threaded `libx264`, `ultrafast`, `yuv420p`, and no audio. A result is an ordered manifest, not a joined MP4. Inputs, individual segments, and manifests are each capped at 64 MiB and handled in memory. Segment boundaries and checkpoint configuration are fixed at enqueue.

Default deployment settings include a 30-second lease, 10-second heartbeat, two-hour attempt runtime cap, two global speculation slots, a 60-second minimum speculation runtime, and a 30-second stall threshold. Tests deliberately shorten those settings. A checkpoint interval of two segments is a configuration default, not an experimentally established optimum.

Cleanup is dry-run by default. Explicit deletion considers only unreferenced objects of terminal attempts older than 24 hours. It marks committed checkpoints, winners, and their referenced segments first; invalid roots stop deletion. Inputs are never collected, and committed checkpoint/winner roots are retained indefinitely. This favors recovery safety over bounded long-term storage consumption.

The packaged target is Linux AMD64. Local credentials are development-only. Authentication, TLS, backups, retention policies, and replicated storage are not production-ready features of this deployment.

## 9. Correctness verification and execution limits

The recorded verification includes:

- 30 C++ tests: one utility test, 25 PostgreSQL tests, and four artifact/process tests.
- Complete suite passes with GCC Debug, Clang Debug, and AddressSanitizer/UndefinedBehaviorSanitizer against real PostgreSQL and MinIO.
- Eight acceptance scenarios covering worker/server crashes, committed and uncommitted progress, exact-boundary faults, fixed/adaptive speculative wins, actual loser termination, FFmpeg resume/output comparison, malformed video, cleanup safety, and worker-side object-storage failure.
- MinIO restart with winner-manifest and segment verification, PostgreSQL immediate crash/restart with committed-state checks, and zero reported database invariant violations.
- Formatting, syntax, static-analysis, and Compose configuration checks.

These results come from the existing recorded verification; writing this summary did not rerun the full suite.

Important gaps remain: the Docker socket was inaccessible, so images and the Compose deployment were not actually executed here. Hosted CI and a full vcpkg build were not exercised. TSan built but failed to start with an unexpected-memory-mapping error, including outside the sandbox; that is unavailable race validation, not a passed race check. The working integration route ran real services directly on the host with private temporary storage.

## 10. Performance results

There are two saved datasets: a 20-run smoke matrix with 80 completed jobs and a 72-run interval/policy evaluation with 288 completed jobs. Together that is 92 runs and 368 jobs, but only four jobs per run. Most enabled-checkpoint comparisons have two runs each; matching interval-zero baselines have six. Smoke configurations have one run each.

The measurements used GCC Debug, local services, 12 tiny synthetic segments per job, and nominal 40 ms segment durations. The slow-worker trace delays segments after the first four to 600 ms each. It injects waiting, not measured CPU contention. The four-job “saturated” workload is a burst, not a demonstrated steady-state saturation test.

The recorded p95 and p99 both select the maximum of four samples in every run. Therefore the following latency statistic is **mean run maximum**: average the slowest job from each matching run. It is not a reliable population p95/p99.

### Slow-worker workload

| Configuration | Runs / jobs | Mean run maximum (s) | Worker wall seconds/job | Recomputed segments/job |
|---|---:|---:|---:|---:|
| No checkpoints, speculation off | 6 / 24 | 5.297 | 1.730 | 0 |
| No checkpoints, fixed speculation | 6 / 24 | 1.296 | 0.883 | 1.25 |
| No checkpoints, adaptive speculation | 6 / 24 | 1.305 | 0.892 | 1.25 |
| Checkpoint every segment, fixed speculation | 2 / 8 | 1.784 | 1.177 | 0.25 |
| Checkpoint every two segments, fixed speculation | 2 / 8 | 1.558 | 1.006 | 0.25 |
| Checkpoint every five segments, fixed speculation | 2 / 8 | 1.404 | 0.971 | 1.25 |

Fixed speculation without checkpoints reduced the observed mean run maximum by **75.5%** relative to speculation off. Adding checkpoints every two segments reduced repeated completed work by **80%** relative to fixed speculation without checkpoints, but made the mean run maximum **20.2% worse** and worker wall time/job **14.0% higher**.

Worker wall seconds include waiting and I/O; they are not CPU seconds. A healthy speculative copy can reduce occupied wall time by canceling an original that would otherwise spend seconds sleeping, even though it duplicates work.

### Clean burst, speculation off

| Checkpoint interval | Runs / jobs | Mean run maximum (s) | Change from no checkpoints |
|---|---:|---:|---:|
| Disabled | 6 / 24 | 1.263 | baseline |
| Every segment | 2 / 8 | 1.821 | +44.2% |
| Every two segments | 2 / 8 | 1.555 | +23.1% |
| Every five segments | 2 / 8 | 1.360 | +7.7% |

The smoke worker-kill case also shows that checkpoints can eliminate the four lost completed segments at the configured crash boundary. Without speculation, its maximum latency remained about 5.4 seconds: checkpoint reuse does not remove lease-expiry, reaping, backoff, and dispatch delays. Each of those smoke configurations has only one run.

## 11. Analysis: what the results mean

The central hypothesis is **partially supported**. Checkpoint reuse reduces repeated segment work, and speculation helps this deliberately slow trace. But checkpoint-assisted speculation does not outperform restart-from-zero speculation in these short-job measurements. Adaptive scheduling has not convincingly beaten the simpler fixed policy.

A likely architectural cost is full-prefix validation. At each checkpoint, the server downloads and verifies all segments in that prefix; completion verifies the final prefix again. For a clean 12-segment job, intervals 1, 2, and 5 imply 78, 42, and 15 checkpoint segment validations, plus 12 at completion. For fixed checkpoint interval, cumulative segment validations grow roughly quadratically with segment count. This is a code-derived scaling risk, not a measured component-level attribution of every millisecond.

Recorded checkpoint publication events average roughly 26–28 ms in the repeated evaluation, substantial beside a nominal 40 ms segment. More expensive computation might make saved work outweigh that overhead, but that remains an untested break-even hypothesis. Larger video objects could also increase validation traffic.

The evaluation has several limitations:

- Small trial counts, fixed configuration order, and no confidence intervals or declared precision target.
- Shared database/storage history and accumulated adaptive reference samples, without exported per-run training/fallback decisions.
- No immutable per-run build identity or complete host/resource metadata; the two datasets were collected at different development points.
- No sustained arrival-rate study, heterogeneous job sizes, or real FFmpeg performance sweep.
- No CPU-time, complete storage/network-byte, memory, or database-contention accounting. Checkpoint-byte totals count manifests, not all data transfer.
- Partial abandoned work and missing terminal logs can undercount attempt cost; temporary log paths are not a durable experiment archive.

These limitations prevent claims about production p99, sustainable throughput, CPU efficiency, high-load fairness, or adaptive superiority. The normalized repeated-work comparison is 1.25 versus 0.25 segments/job; comparing raw totals across unequal job counts would exaggerate the reduction.

## 12. Next steps and project decisions

The current results should remain labeled a pilot study. Fixed speculation is the reference policy; adaptive scheduling remains experimental. No production checkpoint interval should be selected from this evidence alone.

The next performance milestone should:

1. Freeze an optimized Release build, record full provenance, and archive logs with raw samples.
2. Use matched saved arrival/fault traces, equal trial counts, randomized configuration order, and controlled warm/reset state. Separate adaptive training from evaluation and log its decisions.
3. Sweep segment cost, payload size, checkpoint interval, and actual FFmpeg workloads. Measure CPU, memory, storage requests/bytes, partial wasted work, and cancellation behavior.
4. Establish sustainable capacity, then test continuous arrivals below and near that capacity, including overload. Measure fresh-job queue wait and whether speculation gets capacity under backlog.
5. Choose trial counts using a stated uncertainty/precision goal, with run-level comparisons rather than treating all jobs as independent. Validate output and database invariants after each trial.
6. Report the break-even region where checkpoint reuse saves more measured resources than publication/validation costs, even if the result is unfavorable for some workloads.

Separately, production hardening would require authentication/TLS, backups with restore tests, storage replication and failure-domain planning, retention policies, resource limits, and compatible-runner TSan/container/CI verification. Those are distinct from completing the local research implementation.

## 13. Repository guide and reproduction

| Path | Purpose |
|---|---|
| [README.md](README.md) | Installation and quick start. |
| [PROJECT_PLAN.md](PROJECT_PLAN.md) | Original detailed architecture and beginner-oriented design rationale; some planned technology choices were refined during implementation. |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Configuration, video usage, cleanup, benchmark commands, and failure boundary. |
| [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) | Delivered features, recorded verification, and execution limits. |
| [proto/queue/v1/queue.proto](proto/queue/v1/queue.proto) | RPC and data contracts. |
| [src/](src/) / [include/ddtq/](include/ddtq/) | Queue, worker, artifact, CLI, and database implementation. |
| [migrations/](migrations/) | Persistent schema and runtime-cap migration. |
| [tests/](tests/) / [scripts/](scripts/) | Integration scenarios, storage checks, and local demo tooling. |
| [results/PERFORMANCE_ANALYSIS.md](results/PERFORMANCE_ANALYSIS.md) | Detailed evidence-based performance interpretation and proposed study design. |
| [results/evaluation.json](results/evaluation.json) / [results/smoke.json](results/smoke.json) | Original measured data; retain historical metric caveats when using them. |
| [results/performance_summary.csv](results/performance_summary.csv) | Normalized per-configuration summaries. |

After installing the dependencies in the README, the main local workflow is:

```sh
cmake --preset dev
cmake --build --preset dev -j2
bash scripts/demo.sh
```

The demo creates private temporary services, runs verification, and stops its services afterward. Temporary paths from earlier sessions may no longer exist. Follow the README for a clean setup rather than assuming extracted dependencies are still available.

To regenerate normalized summaries from the saved measurements without starting services or collecting new measurements:

```sh
python3 tools/analyze_performance.py
```

For new performance measurements, use a Release build and the benchmark commands in the operations guide; changing build type alone does not fix the experimental-design limitations above.

## 14. Conclusion

This project implements a durable, checkpoint-aware distributed execution system with explicit failure semantics, competing attempts, fenced publication, real storage integration, and substantial correctness verification. Its most valuable engineering contribution is making recovery and result ownership precise rather than assuming workers or networks behave perfectly.

The performance conclusion is conditional and honest: speculation helps the tested straggler workload; checkpoints reduce duplicated completed work; their overhead currently outweighs that saving on very short synthetic jobs. The strongest next step is a controlled study that locates the break-even point and tests realistic sustained workloads—not a claim that the existing pilot already proves production performance.
