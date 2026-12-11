# Durable Distributed Task Queue

A C++20 queue with durable checkpoints, resumable execution, and speculative copies for slow workers. PostgreSQL owns job state and winner selection; MinIO holds immutable video segments and manifests.

The project implements all five planned feature milestones: the durable core, checkpointed retries, fixed speculation, progress-aware scheduling, and evaluation tooling. The deployment remains a local research/demo system with single-instance storage. See [the project plan](PROJECT_PLAN.md), [operations guide](docs/OPERATIONS.md), and [implementation status](docs/IMPLEMENTATION_STATUS.md).

## Build and run the demo

On Ubuntu 24.04, install development dependencies:

```sh
sudo apt-get update
sudo apt-get install cmake ninja-build g++ pkg-config libssl-dev libpqxx-dev \
  libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
  libgtest-dev libcurl4-openssl-dev prometheus-cpp-dev postgresql-16 ffmpeg curl python3
cmake --preset dev
cmake --build --preset dev -j2
bash scripts/demo.sh
```

The demo downloads a pinned, checksum-verified Linux AMD64 MinIO package when needed. Set `MINIO_BIN` to use an existing binary. It starts private PostgreSQL and MinIO instances under `/tmp`, runs the C++ tests and recovery scenarios, checks database invariants, restarts persistent services, and stops its services afterward. Test artifacts are retained for inspection.

## Docker deployment

```sh
docker compose --profile observability up --build -d
docker compose run --rm cli --action enqueue --handler synthetic --key example --payload hello --segments 20 --segment-ms 250 --checkpoint-interval 2
docker compose run --rm cli --action get --job JOB_UUID --json true
docker compose logs -f server-a server-b worker-a worker-b worker-c
docker compose stop
```

PostgreSQL and MinIO volumes survive `stop`. Grafana runs at localhost:3000, Prometheus at localhost:9090, MinIO at localhost:9000, and the two gRPC servers at localhost:50051 and localhost:50052. Credentials, video usage, and scheduler controls are documented in [OPERATIONS.md](docs/OPERATIONS.md). The packaged MinIO image targets AMD64.

## How recovery works

A worker uploads immutable segments and periodically publishes a complete manifest of its finished prefix. PostgreSQL records the best committed checkpoint. A replacement pins that checkpoint when it claims the job, validates inherited objects, and starts at the next segment.

A speculative attempt follows the same path while its original attempt is still alive. Both may compute, but a database transaction selects one visible winning manifest. Attempt IDs and database-time lease checks prevent stale workers from replacing that result. Heartbeats tell losing workers to stop, including interrupting their FFmpeg process group.

## Configuration

Local processes read `DATABASE_URL`. Object storage uses `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, and `S3_SECRET_KEY`.

```sh
export DATABASE_URL='host=localhost dbname=queue user=queue password=YOUR_PASSWORD connect_timeout=3'
export S3_ENDPOINT=http://localhost:9000
export S3_BUCKET=queue
export S3_ACCESS_KEY=ddtq-local
export S3_SECRET_KEY=ddtq-local-secret
build/dev/queue_migrate
build/dev/queue_artifacts --action init
build/dev/queue_server --listen 127.0.0.1:50051 --metrics 127.0.0.1:9091 --policy fixed
build/dev/queue_worker --server localhost:50051 --slots 2
```

Run long-lived commands in separate terminals. Defaults are a 30-second lease, 10-second heartbeat, two-hour hard attempt deadline, five retry rounds, two global speculative slots, and checkpoints every two segments. The structured job specification pins segment counts and durations at enqueue. The compatibility API also accepts plain text jobs that produce a synthetic database result.

## Tests and evaluation

```sh
ctest --preset dev -R queue_unit
bash scripts/demo.sh
DDTQ_BENCHMARK=true bash scripts/demo.sh
cmake --preset asan
cmake --build --preset asan -j2
bash scripts/demo.sh "$PWD/build/asan"
```

The benchmark smoke matrix saves raw samples in `results/smoke.json`. For larger runs and checkpoint-interval sweeps, see the operations guide. Small sample p99 values are exploratory; the smoke report is evidence that the experiment works, not a production performance claim.

Recorded results include [20 smoke runs](results/REPORT.md) and [72 repeated evaluation runs](results/EVALUATION.md), with raw data alongside each report. On these short synthetic jobs, checkpoints reduce repeated segments but their storage overhead can outweigh the saved execution time.

Read the [performance analysis](results/PERFORMANCE_ANALYSIS.md) for normalized comparisons, metric limitations, architecture implications, and the next evaluation plan. The four-job runs' reported p95/p99 values are actually run maxima; these measurements are a pilot study, not a rigorous production performance characterization.

The suite checks concurrent claims, terminal replay, lease-boundary races, checkpoint replay, monotonic prefixes, global speculation capacity, fresh-job priority, object integrity, manifest ownership, subprocess cancellation, real worker/server crashes, FFmpeg resume, losing-attempt cancellation, and safe orphan cleanup.

## Implementation notes

The database adapter and database-only tests use C++17 to match Ubuntu libpqxx 7.8's binary ABI; application code uses C++20. CMake supports GCC and Clang. A pinned vcpkg baseline is provided as an alternative dependency route, but Ubuntu packages are the exercised route.

Base Ubuntu and PostgreSQL images are pinned by digest. The MinIO download is pinned by release and SHA-256. Ubuntu package repositories and optional monitoring-image tags are not immutable snapshots.

Durability assumes intact PostgreSQL and MinIO volumes. The project permits duplicate execution and publishes one visible result. Replicated storage, arbitrary external side effects, authentication/TLS, and host/volume-loss recovery remain outside the demo's guarantee.
