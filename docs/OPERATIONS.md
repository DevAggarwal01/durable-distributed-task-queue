# Running and understanding the queue

## Build and demo

On Linux with the dependencies listed in the README installed:

```sh
cmake --preset dev
cmake --build --preset dev -j2
bash scripts/demo.sh
```

The demo downloads a checksum-verified MinIO binary if `MINIO_BIN` is unset, creates private PostgreSQL and MinIO storage under `/tmp`, and runs the real failure scenarios. It prints job IDs, resume offsets, attempt outcomes, and retained log paths. It stops the private services afterward. It does not use an existing database.

For the complete local deployment:

```sh
docker compose --profile observability up --build -d
docker compose run --rm cli --action enqueue --handler synthetic --key example --payload hello --segments 20 --segment-ms 250 --checkpoint-interval 2
docker compose run --rm cli --action get --job JOB_UUID --json true
```

Services are reachable on localhost: queue A at 50051, queue B at 50052, MinIO at 9000, MinIO console at 9001, Prometheus at 9090, Grafana at 3000, and server A's raw metrics at 9091. Grafana's local login is `admin` / `local-demo-only`. MinIO's local login is `ddtq-local` / `ddtq-local-secret`. These are development credentials.

The default speculation policy in Compose is `fixed`, with a 60-second minimum runtime and a 30-second stall threshold. Short clean demo jobs therefore will not normally speculate. The acceptance scenarios use shorter thresholds and deliberately slowed workers so speculation is repeatable.

## Video jobs

All job configuration is fixed at enqueue. A video job pins its input object version and SHA-256 digest. The number of segments and each segment's duration describe fixed boundaries; choose them to cover the input duration.

For local executables with `DATABASE_URL` and S3 environment variables set:

```sh
build/dev/queue_cli --action enqueue --handler ffmpeg --input sample.mp4 --segments 10 --video-segment-seconds 1 --checkpoint-interval 2 --key video-example
```

The worker uses FFmpeg `libx264`, `ultrafast`, single-thread encoding, `yuv420p`, no audio, and MPEG-TS segment files. The result is an ordered manifest of independently decodable segments. It is not a concatenated MP4. Each input, segment, and manifest is limited to 64 MiB in this version. The acceptance test generates a small video, crashes after segment two, resumes, decodes every output, and compares segment digests against a clean run.

Inspect or retrieve a result:

```sh
build/dev/queue_artifacts --action manifest --ref 'RESULT_REFERENCE_JSON'
build/dev/queue_artifacts --action get --ref 'SEGMENT_REFERENCE_JSON' --file segment.ts
```

## Scheduling controls

Both servers should use the same configuration:

- `--policy off|fixed|adaptive` chooses speculation behavior.
- `--minimum-runtime-ms 60000` and `--stall-ms 30000` configure the fixed baseline.
- `--minimum-samples 30` controls adaptive fallback.
- `--speculation-cap 2` allows one or two global leases; two rows are seeded in PostgreSQL.
- `--lease-seconds 30`, `--runtime-seconds 7200`, and `--pool-size 8` configure execution leases and database capacity.
- `--video-runtime-seconds 7200` can set a different cap for video jobs. The applicable runtime cap is saved on the job at enqueue and reused by every attempt.
- `--metrics 127.0.0.1:9091` exposes Prometheus metrics.

Adaptive scheduling uses recent segment duration averages, time since progress, and up to 1,000 reference observations in the same handler/size bucket. It starts a replacement when the estimate is at least 25% faster. With too few observations it uses the fixed baseline. Each launch still needs a job lock, a free global slot, and a different worker instance. Fresh jobs take priority.

Workers accept `--slots`, `--worker-id`, `--host-id`, and `--heartbeat-ms`. Failure controls for the demo are `--slowdown`, `--slow-after`, `--crash-after-upload`, and `--crash-after-checkpoint`. A slowdown affects execution while the independent heartbeat loop remains healthy.

`--crash-after-segment` stops after reporting a segment and any checkpoint due at that boundary, independently of whether checkpointing is enabled. Benchmarks use it for matching fault boundaries.

## Safe cleanup

```sh
build/dev/queue_artifacts --action gc
build/dev/queue_artifacts --action gc --delete true
```

The first command previews candidates. The second deletes only unreferenced objects belonging to terminal attempts whose end time is older than 24 hours. It reports exactly which versioned objects were deleted. Deleted versions cannot be recovered through this project; retain object-store backups if needed.

The collector first marks every committed checkpoint and winning manifest and every segment they reference. It never collects input objects. Active attempts are excluded. New manifests may contain only the publishing attempt's own objects plus its pinned inherited prefix, so an old terminal attempt cannot acquire new references to an unmarked orphan while collection runs. A missing or invalid root stops collection before deletion.

Checkpoints are retained indefinitely in this initial experiment. This deliberately preserves inherited output when the original producing attempt loses. Automated job-retention deletion and production backup policies remain operational extensions.

## Benchmarks

With private services started by the harness:

```sh
DDTQ_BENCHMARK=true bash scripts/demo.sh
```

This runs a small 20-run matrix and saves `results/smoke.json`. It exercises checkpointing on/off and speculation on/off for low load, burst load, worker death, live slowdowns, and mixed faults. A fixed segment boundary drives worker-death injection. The same segment sizes, arrivals, and slowdown pattern are used for corresponding modes.

Generate a readable summary with `python3 tools/report.py`. The checked-in `results/REPORT.md` summarizes the smoke run; `results/EVALUATION.md` summarizes the repeated interval/policy comparison.

For larger experiments against a disposable migrated database and initialized MinIO:

```sh
export DDTQ_TEST_DATABASE_URL="$DATABASE_URL"
python3 tools/benchmark.py build/dev --jobs 100 --repeats 3 --intervals 1,2,5 --adaptive --output results/benchmark.json
```

The harness can also run the repeated study without manual service setup:

```sh
DDTQ_BENCHMARK=true DDTQ_BENCHMARK_REPEATS=2 DDTQ_BENCHMARK_INTERVALS=1,2,5 \
DDTQ_BENCHMARK_ADAPTIVE=true DDTQ_BENCHMARK_WORKLOADS=clean_saturated,slow \
DDTQ_BENCHMARK_OUTPUT="$PWD/results/evaluation.json" bash scripts/demo.sh
python3 tools/report.py --input results/evaluation.json --output results/EVALUATION.md
```

The report includes raw job samples, sample count, p50/p95/p99, throughput, queue wait, wall-clock worker time, recomputed segments, checkpoint bytes/publication time, reclaim delay, and speculative wins. Worker time is time spent in attempts, including I/O; it is not CPU cycles. Small-sample p99 values are explicitly marked exploratory. Repeat runs and use a controlled machine before making performance claims.

The checked-in reports were collected with GCC Debug executables and deliberately short synthetic segments. They demonstrate the protocol and its overhead. For performance research, build with `cmake --preset release` and `cmake --build --preset release`, then pass `build/release` to the benchmark driver on a controlled host. Record the compiler, FFmpeg version, CPU limits, and storage configuration with those results.

## Failure and durability boundary

Jobs and references are authoritative only after PostgreSQL commits. Uploading an object never publishes a result. A replacement uses only the checkpoint selected at claim time; heartbeat progress may be ahead of that checkpoint and can be lost.

Persistent volumes survive process restarts. Single-instance PostgreSQL and MinIO remain availability dependencies, and host/volume loss is outside the recovery guarantee. TLS, authentication, replicated storage, input retention, and backups are production extensions. Linux AMD64 is the packaged demo target.
