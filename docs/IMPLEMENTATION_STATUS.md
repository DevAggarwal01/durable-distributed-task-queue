# Implementation status

All five feature milestones are implemented for the Linux AMD64 demo. See [the architecture plan](../PROJECT_PLAN.md), [README](../README.md), and [operations guide](OPERATIONS.md).

## Delivered

| Milestone | Implementation |
|---|---|
| Durable queue | PostgreSQL transactions, migrations, bounded connection pools, two stateless gRPC servers, idempotent enqueue, concurrent claims, fenced leases, heartbeat renewal, terminal replay, five retry rounds, reaping, CLI and workers. |
| Checkpoints | Versioned immutable MinIO objects, conditional writes, SHA-256 verification, Protobuf manifests, full-prefix publication, pinned resume, synthetic handler and FFmpeg subprocess handler. |
| Speculation | Fixed stall policy, one copy per round, deployment-wide database slots, different-worker placement, preference for other hosts, transactional winner selection, slot recovery and loser cancellation. |
| Adaptive policy | Recent segment-duration average, stalled-segment adjustment, handler/size-bucket reference samples, minimum sample fallback, startup allowance, and 25% projected-savings margin. |
| Evaluation/demo | Prometheus metrics and Grafana provisioning, artifact CLI, safe cleanup, deterministic fault points, real storage tests, one-command demo, 2x2 benchmark, interval sweep, raw JSON samples and Markdown report generator. |

## Verification

The C++ suite contains 30 tests: one utility test, 25 PostgreSQL tests, and four object-storage/process tests. GCC debug, Clang debug, and AddressSanitizer/UndefinedBehaviorSanitizer builds passed the complete suite against real PostgreSQL and MinIO.

Eight acceptance scenarios cover two-server worker/server crash recovery, committed-prefix recovery, uncommitted-upload recovery, an exact segment-boundary crash, fixed and adaptive speculative wins, actual loser termination, FFmpeg checkpoint resume and output comparison, malformed-video rejection, cleanup preserving committed roots, and worker-side object-store failure.

The harness restarts MinIO using its existing data directory, verifies winning manifests and segment bytes, crashes PostgreSQL in immediate mode, restarts it, and checks committed state. The invariant checker reported zero violations.

The recorded benchmark includes a 20-run smoke matrix spanning all checkpoint/speculation combinations and five workload types, plus a 72-run repeated interval/policy comparison. Together they contain 368 completed measured jobs. Raw sample counts and variability are retained; these small local runs do not establish production p99 performance. See [the smoke report](../results/REPORT.md) and [the repeated evaluation](../results/EVALUATION.md).

C++ formatting, shell/Python syntax, static analysis, and Compose configuration are checked. CI defines GCC, Clang, sanitizer, formatting, and static-analysis jobs.

## Execution limits

The Docker daemon socket is inaccessible to this session. Compose configuration validates, but the images and hosted CI have not been executed here. Real PostgreSQL, MinIO, gRPC, and FFmpeg tests ran directly on the host using private storage under `/tmp`.

ThreadSanitizer builds but cannot start on this host: it exits with `FATAL: ThreadSanitizer: unexpected memory mapping`, both inside and outside the sandbox. This is recorded as unavailable validation, not a passed race check. The separate `tsan` preset is available for a compatible runner.

The pinned vcpkg manifest is an alternative build route; its prometheus-cpp feature names were checked, but full vcpkg builds have not run here. Verification uses extracted Ubuntu packages, libpqxx 7.8, gRPC 1.51, libcurl 8.5, prometheus-cpp 1.0, and a checksum-verified MinIO release.

For this session's extracted dependencies:

```sh
export LD_LIBRARY_PATH=/tmp/ddtq-deps/root/usr/lib/x86_64-linux-gnu
export MINIO_BIN=/tmp/ddtq-tools/minio-root/usr/local/bin/minio
bash scripts/demo.sh
```

For a clean machine, use the README's package-install instructions.

## Implementation decisions and limits

- libcurl's built-in AWS signing replaces the full AWS SDK, reducing build dependencies.
- A small standard-library CLI and JSON event logger replace CLI11/spdlog for this bounded command surface.
- Terminal replay uses attempt/operation/content fingerprints. Checkpoint replay uses request UUIDs. Repeated heartbeats can renew a live lease and never lower progress.
- Enqueue, completion, and checkpoint replay check committed database records before fetching artifacts. Accepted requests can therefore return their recorded outcome during an object-store outage; a test exercises this through a separate server with an unreachable S3 endpoint.
- The job stores its best versioned manifest reference directly, plus the prefix length. Checkpoint rows retain the publication history.
- Runtime limits are snapshotted on jobs at enqueue; retries keep that cap even if a different server claims them. Video jobs can use a separate configured runtime cap.
- S3 bucket/endpoint configuration is deployment-wide. References pin key, version ID, size, and digest.
- The synthetic and video specifications pin boundaries and checkpoint interval at enqueue. Inputs, individual segments, and manifests are capped at 64 MiB.
- FFmpeg produces independently decodable MPEG-TS segments, without audio; the result is their ordered manifest.
- Checkpoints and winning roots are retained indefinitely. Cleanup removes unreferenced objects of old terminal attempts and never deletes inputs.
- Database sampling and persistent-state gauges complement RPC histograms and structured per-attempt worker events.
- The database adapter and database tests use C++17 for Ubuntu's libpqxx ABI. Application/concurrency code uses C++20.
- Ubuntu/PostgreSQL base images use digests and MinIO uses a release/checksum. Ubuntu package repositories and optional monitoring tags remain mutable.
- Replicated storage, host/volume-loss recovery, authentication/TLS, arbitrary external side effects, automated input/job retention, and multi-region operation remain outside the project's declared scope.
