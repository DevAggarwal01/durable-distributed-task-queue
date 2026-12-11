# Durable Distributed Task Queue

## Project plan and architecture guide

This document explains what we are building, why it is designed this way, and how we will prove that it works. It assumes no previous distributed-systems experience.

The project is a C++20 task queue that can:

- keep accepted jobs across process restarts;
- recover work after a worker crashes;
- resume long jobs from durable checkpoints instead of starting over;
- start a second copy when a healthy worker is unusually slow;
- allow competing copies to run while publishing exactly one result;
- explain its behavior through logs, metrics, tests, and a reproducible demo.

### Implementation status

All five feature milestones now have implementations: the durable queue core; immutable MinIO objects and checkpointed retries; FFmpeg and deterministic synthetic handlers; fixed and adaptive speculation with global slots; metrics, safe orphan cleanup, fault scenarios, and a reproducible benchmark matrix. See [README.md](README.md) for commands and [OPERATIONS.md](docs/OPERATIONS.md) for detailed usage.

The implementation retains the original intact-volume failure model. The recorded smoke experiment demonstrates all four checkpoint/speculation modes; larger repeated experiments are needed for performance conclusions. Checkpoint and winning-result roots are retained indefinitely; cleanup currently removes only unreferenced objects from old terminal attempts.

The current implementation uses terminal-operation fingerprints for replay instead of a general request-ID ledger. An identical completion or failure for an attempt returns its recorded success; a different terminal request conflicts. Repeated heartbeats may extend a live lease again and never decrease progress. Claim retries remain disabled. The database adapter and database tests compile as C++17 to match Ubuntu's libpqxx 7.8 ABI; application code uses C++20, and database types stay private to the adapter.

The demonstration workload is segmented video encoding with FFmpeg. A video is split into independently decodable segments. A worker periodically records a durable checkpoint containing the completed prefix. If that worker disappears, its replacement starts after the checkpoint. A deterministic synthetic handler is also included because it makes races and failures repeatable in tests.

The most interesting experiment is not merely whether speculation reduces latency. It is whether **starting a speculative copy from a checkpoint** reduces long-tail latency with less duplicated computation than starting the copy from the beginning.

---

## 1. What a task queue does

A producer submits a description of some work, called a **job**. The queue remembers that job until a **worker** has capacity and asks for work. The worker performs the job and sends the outcome back to the queue.

This becomes difficult when machines and networks fail:

- A producer may send a job successfully but never receive the response.
- A worker can disappear halfway through a job.
- A worker can be alive but run extremely slowly.
- A queue server can crash just after changing the database.
- Two workers can believe they are allowed to finish the same job.
- A message can arrive late, be duplicated, or be retried.

The design cannot assume that every request is delivered exactly once or that a process remains alive after it starts an operation. Instead, it stores the important facts durably and makes repeated operations safe.

### Important terms

- **Durable:** committed information survives the crash and restart of a process.
- **Lease:** temporary permission for a worker to execute a job.
- **Attempt:** one worker's execution of a job under one lease.
- **Heartbeat:** a periodic request that renews an attempt's lease and reports progress.
- **Checkpoint:** a durable description of a completed prefix of the work.
- **Manifest:** a small file that lists immutable output objects in their correct order.
- **Retry:** another attempt after previous attempts are no longer usable.
- **Speculative attempt:** a second attempt started while the first is still alive but appears slow.
- **Idempotent operation:** an operation that is safe to repeat and returns the same logical outcome.
- **Tail latency:** the completion time of the slowest fraction of jobs, such as p95 or p99.

---

## 2. The guarantees we will and will not make

Precise promises are more useful than saying the system is simply "reliable."

### 2.1 Guarantees

The first version provides these guarantees when the PostgreSQL and MinIO data volumes remain intact:

1. Once `Enqueue` commits, the job survives queue-server and worker restarts.
2. A job may execute more than once, but at most one result becomes visible.
3. An expired or superseded attempt cannot later replace the visible result.
4. A committed checkpoint survives worker and queue-server restarts.
5. A retry resumes from the best committed checkpoint available when it is claimed.
6. Duplicate mutation requests return a stable result and do not apply the mutation twice.
7. Work abandoned by a crashed worker becomes eligible again after its lease expires.
8. A job eventually becomes `succeeded` or `dead` if services keep running and each RPC eventually succeeds or fails.

This is **at-least-once execution with effectively-once result publication**. "At least once" means duplicate execution is possible. "Effectively once" means consumers see one committed winner even if several attempts ran.

Exactly-once execution is not promised. It is generally impossible to guarantee for arbitrary external side effects after crashes. A worker might send an email, crash before recording success, and then cause a retry to send the email again. The demonstration handlers avoid this problem by producing immutable objects and publishing only a database pointer to the winner.

### 2.2 Failure boundary

The first deployment survives:

- a worker process crash;
- either queue-server process crashing and restarting;
- all application processes restarting;
- delayed, duplicated, or lost RPC responses;
- a lease expiring while an old worker is still running;
- concurrent checkpoint or completion requests;
- an object upload that succeeds before the database publication fails.

The first deployment does **not** promise continued availability or recovery after:

- loss or corruption of the PostgreSQL volume;
- loss or corruption of the MinIO volume;
- loss of the host containing those volumes;
- simultaneous permanent loss of the database or object store;
- a malicious administrator changing database or object data;
- a network partition that prevents workers from reaching the queue for longer than their leases.

PostgreSQL and MinIO are single instances in the initial Docker Compose deployment. Therefore, the project is crash-durable under an intact-storage model, but it is not initially a highly available storage system. PostgreSQL replication and distributed object-storage deployment are worthwhile production extensions, not requirements for the core experiment.

---

## 3. System overview

```text
                           gRPC
  Producer / CLI  ----------------------+
                                         |
                                         v
                              +---------------------+
                              | Queue server A      |
                              | Queue server B      |
                              | stateless C++20     |
                              +----------+----------+
                                         |
                         SQL transactions|        object metadata checks
                                         v
                              +---------------------+
                              | PostgreSQL          |
                              | source of truth     |
                              +---------------------+
                                         ^
                                         | claims, heartbeats,
                                         | checkpoints, completion
                              +----------+----------+
                              | Workers (3 or more) |
                              | bounded slots       |
                              | FFmpeg / synthetic  |
                              +----------+----------+
                                         |
                                         | immutable inputs, segments,
                                         | checkpoint and result manifests
                                         v
                              +---------------------+
                              | MinIO               |
                              | object storage      |
                              +---------------------+
```

### 3.1 Queue servers

Two identical C++20 servers expose gRPC endpoints. They contain no authoritative in-memory job state, so either server can handle any request. Both may scan for expired leases. Database row locks ensure that only one server applies a conflicting transition.

Running two servers demonstrates that correctness does not depend on one scheduler process. It does not make PostgreSQL or MinIO highly available.

### 3.2 PostgreSQL

PostgreSQL is the single coordination authority. It owns:

- whether a job is ready, running, successful, or dead;
- which attempts exist and whether their leases are still valid;
- the current retry round;
- the best committed checkpoint;
- ownership of speculation capacity;
- the one visible result.

Using one transactional authority avoids a much harder design in which queue servers must reach consensus with each other.

### 3.3 MinIO

Large binary objects do not belong in frequently locked database rows. MinIO holds:

- pinned input objects;
- encoded segment files;
- checkpoint manifests;
- final result manifests.

Objects are written before their references are published in PostgreSQL. An uploaded but unpublished object is an invisible orphan and can be removed later. A database row must never point to an object that has not finished uploading.

### 3.4 Workers

A worker has a fixed number of execution slots. It asks for no more jobs than it can run, performs the expensive handler outside database transactions, and uses a separate control loop for heartbeats. FFmpeg runs as a subprocess so the worker can interrupt a losing attempt.

Workers are not trusted as the authority on lease validity. The database decides whether a lease is live whenever a mutation is committed.

---

## Technology stack

The stack is deliberately conservative. The project should be challenging because of its distributed-systems behavior, not because it depends on experimental frameworks. Exact dependency versions will be pinned in the vcpkg manifest and container files so that builds remain reproducible. The plan names stable version families or minimum language standards rather than whichever release happens to be newest.

### Application and build tools

| Technology | Role | Why it was chosen |
|---|---|---|
| C++20 | Queue servers, workers, CLI, artifact tools, and benchmark driver | Modern standard-library concurrency and type-safety while remaining widely supported by current GCC and Clang toolchains. |
| CMake and CMake Presets | Project configuration and repeatable developer/CI builds | The standard build-system choice for a portable C++ project. Presets keep local and CI options consistent. |
| Ninja | Default build executor | Fast incremental and parallel builds with concise output. |
| vcpkg manifest mode | C++ dependency management | Records direct dependencies and a pinned registry baseline in the repository. It integrates cleanly with CMake. |
| GCC and Clang | Supported compilers | Building with both catches portability problems and allows use of both compiler ecosystems' diagnostics. |
| Docker and Docker Compose | Local deployment and integration-test environment | Provides repeatable PostgreSQL, MinIO, queue-server, worker, and observability environments without requiring manual host setup. |

The supported development environment is Linux. The containers and CI use a pinned Linux base-image digest. Supporting Windows or macOS as execution targets is not a first-version requirement, although developers may use them as Docker hosts.

### Communication and data formats

| Technology | Role | Why it was chosen |
|---|---|---|
| gRPC C++ | Producer, worker, and status APIs | Generates typed clients and servers, supports deadlines and status codes, and works well for internal service-to-service communication. |
| Protocol Buffers | RPC messages and versioned checkpoint/result manifests | Compact, strongly typed, and designed for backward-compatible schema evolution. Using it for both APIs and manifests reduces the number of serialization systems. |
| UUID version 4 | Job, attempt, checkpoint, and request identifiers | IDs can be created independently without coordinating with a central sequence. They are identifiers only; ordering always comes from database fields. |
| SHA-256 through OpenSSL | Request fingerprints and artifact digests | Provides a widely supported content-integrity primitive without implementing cryptography ourselves. |

Protobuf field numbers are never reused after release. New fields are added compatibly, and persisted manifests include an explicit schema version. Internal database timestamps, not UUIDs or client timestamps, determine ordering.

### Durable storage and coordination

| Technology | Role | Why it was chosen |
|---|---|---|
| PostgreSQL | Authoritative job state, leases, retries, idempotency, and winner selection | Durable ACID transactions, constraints, row locks, and `SKIP LOCKED` provide the coordination features the protocol needs. |
| libpqxx | C++ PostgreSQL client | Provides typed C++ transaction handling on top of PostgreSQL's native client library. |
| Versioned SQL migrations plus a small project migration runner | Schema evolution | Keeps every schema change reviewable in the repository and avoids hiding important queue invariants behind an ORM. |
| MinIO | S3-compatible object storage for inputs, segments, and manifests | Easy to run locally while exercising the same object-storage style used by production cloud systems. |
| libcurl with AWS Signature V4 | Worker and server access to MinIO | Implements the required signed S3 PUT/GET/HEAD/LIST/DELETE requests, conditional creation, and version references with fewer build dependencies than the full AWS SDK. See the [libcurl signing documentation](https://curl.se/libcurl/c/CURLOPT_AWS_SIGV4.html). |

The project does not use an object-relational mapper. Queue correctness relies on visible SQL statements, explicit locks, PostgreSQL constraints, and carefully controlled transaction boundaries. A small bounded libpqxx connection pool is implemented in the storage layer; a connection is never held while FFmpeg or an object-store operation runs.

Redis is intentionally not part of the stack. Adding another coordination store would create questions about which database is authoritative without providing a necessary capability for this design.

### Worker and media tools

| Technology | Role | Why it was chosen |
|---|---|---|
| FFmpeg and ffprobe command-line tools | Real segmented-video handler and output inspection | Mature media tooling with controllable segment boundaries; subprocesses can be throttled, killed, and interrupted during fault tests. |
| POSIX process APIs | Launching and cancelling FFmpeg | Give the worker explicit process-group ownership and signal-based cancellation on Linux. |
| Deterministic synthetic handler | Repeatable tests and benchmarks | Simulates segment duration, crashes, stalls, and failures without media-codec variability. |

The project invokes pinned FFmpeg container packages rather than linking libav libraries into the worker. This keeps media integration isolated from the queue protocol and makes subprocess cancellation visible in the demo.

### Service libraries

| Technology | Role | Why it was chosen |
|---|---|---|
| Standard-library JSON event logger | Structured application logging | Emits timestamped, escaped JSON events under a mutex; keeps the small event format dependency-free. |
| prometheus-cpp | Prometheus metric exposition | Supplies counters, gauges, and histograms without designing a custom metrics format. |
| Small standard-library argument parser | Command-line parsing | Validates paired flags and positive integer options for the fixed CLI surface. |
| Standard C++ threading primitives | Worker slots, control loops, and shutdown | Sufficient for the bounded concurrency model; a large asynchronous framework is not required initially. |

Configuration comes from command-line flags and environment variables. Secrets are supplied through the runtime environment or mounted secret files and are never committed to the repository. Configuration is validated at process startup, and invalid configurations fail before the service begins accepting work.

### Testing and quality tools

| Technology | Role | Why it was chosen |
|---|---|---|
| GoogleTest and GoogleMock | C++ unit and component tests | Standard C++ testing tools with good CMake integration. |
| CTest | Test discovery and execution | Integrates test execution with CMake locally and in CI. |
| Docker Compose test profiles | Real PostgreSQL/MinIO integration and end-to-end tests | Exercises actual transaction and object-storage behavior rather than inaccurate in-memory substitutes. |
| Scripted process and endpoint faults | Repeatable crash, slowdown, and storage-partition injection | Fault points stop workers at exact segment/upload/checkpoint boundaries; an unreachable worker-side S3 endpoint exercises storage failure. Toxiproxy is an optional extension for packet-level traces. |
| Docker pause/kill, Linux `tc`, and container CPU limits | Process, scheduling, and slowdown faults | Reproduce worker death, long pauses, packet behavior, and live stragglers. |
| clang-format and clang-tidy | Formatting and static analysis | Enforce a consistent codebase and catch common correctness problems. |
| AddressSanitizer and UndefinedBehaviorSanitizer | Memory and undefined-behavior checks | Detect classes of C++ defects that functional tests may miss. |
| ThreadSanitizer in a separate test job | Data-race detection | Particularly important for worker slots, heartbeat control, and shutdown logic. It runs separately because it cannot be combined with AddressSanitizer. |
| gcov/lcov or LLVM coverage | Test coverage reporting | Highlights untested state transitions and error paths; coverage is guidance, not a correctness guarantee. |

### Observability and demonstration

| Technology | Role | Why it was chosen |
|---|---|---|
| Prometheus | Metric collection | Stores the latency, queue, retry, checkpoint, and speculation measurements required by the experiment. |
| Grafana | Dashboards | Makes recovery events and benchmark tradeoffs understandable during the demonstration. |
| JSON logs written to standard output | Event history | Works naturally with containers and keeps logs available to simple command-line tools without requiring another service. |

An external log database and distributed tracing backend are optional extensions. The first version uses correlation IDs in structured logs because that is enough to reconstruct the protocol without expanding the deployment significantly.

### Continuous integration

CI performs these jobs on every change:

1. configure and build with the pinned vcpkg baseline;
2. check formatting and run clang-tidy;
3. run unit tests with both GCC and Clang;
4. run AddressSanitizer/UndefinedBehaviorSanitizer tests;
5. run ThreadSanitizer tests separately;
6. start the Docker Compose test profile and run database/object-store integration tests;
7. build pinned container images;
8. run a short end-to-end recovery smoke test.

The long fault-injection matrix and performance benchmarks run on demand or on a scheduled dedicated runner. Performance results are not compared across arbitrary shared CI machines because noisy hardware would make the conclusions unreliable.

### Stack summary

```text
Language:          C++20
Build:             CMake Presets + Ninja + vcpkg
API/schema:        gRPC + Protocol Buffers
Coordination:      PostgreSQL + libpqxx
Object storage:    MinIO via libcurl with AWS Signature V4
Media workload:    FFmpeg / ffprobe subprocesses
Logging:           Timestamped JSON events to stderr
Metrics:           prometheus-cpp + Prometheus + Grafana
Testing:           GoogleTest, CTest, real PostgreSQL/MinIO, scripted faults
Quality:           clang-format, clang-tidy, ASan, UBSan, TSan
Deployment:        Linux containers with Docker Compose
```

---

## 4. Architecture decisions

This section records the decisions that were left open in the initial proposal.

### Decision 1: PostgreSQL is the only source of coordination truth

Job state will not be split between server memory, Redis, PostgreSQL, and object storage. All ownership and state transitions go through PostgreSQL transactions.

**Why:** PostgreSQL already provides durable commits, unique constraints, row locking, and crash recovery. One authority makes races explainable and testable.

**Tradeoff:** Database availability and write capacity bound the queue. That is acceptable for this project and more honest than prematurely building a multi-database protocol.

### Decision 2: Execution is at least once; publication has one winner

The queue permits duplicate attempts. A transaction chooses the only winning manifest.

**Why:** Leases cannot prove that an old worker stopped; they only prove that its permission expired. Allowing duplicates while fencing their writes is the standard safe approach.

**Tradeoff:** Handlers that create arbitrary external side effects must provide their own idempotency mechanism. The included handlers publish immutable artifacts and are safe under this model.

### Decision 3: Attempt IDs are fencing tokens

Each claim creates a random UUID attempt ID. Every heartbeat, checkpoint, failure, and completion request carries it. The database accepts the request only if the attempt is active, belongs to the job, and has an unexpired lease.

**Why:** A job ID alone cannot distinguish the current worker from a stale worker that was paused and resumed.

### Decision 4: Use database time for all lease decisions

Servers and workers never compare leases using their local clocks. After acquiring the job lock, a transaction obtains a fresh PostgreSQL `clock_timestamp()` and evaluates the deadline against it. A lease is live only when `lease_deadline > now`; equality is expired.

**Why:** Machine clocks drift. One clock prevents different servers from disagreeing at the boundary.

### Decision 5: Use `READ COMMITTED` plus explicit row locks

Transactions use PostgreSQL's `READ COMMITTED` isolation level. Every job mutation locks the `jobs` row with `SELECT ... FOR UPDATE`, then locks attempt rows, then a speculation-slot row if needed. Queue scans use `FOR UPDATE SKIP LOCKED`.

**Why:** Explicit locking makes the state machine easy to reason about. Serializable isolation would add retry complexity without removing the need for carefully designed invariants.

The global lock order is always:

1. job row;
2. related attempt rows in stable attempt-ID order;
3. speculation-slot row.

No network request, FFmpeg work, object upload, or manifest download occurs while these locks are held.

### Decision 6: Immutable, versioned object references

The MinIO bucket has versioning enabled. Object keys contain the job ID, attempt ID, artifact type, and content digest. Upload uses conditional creation so the same key cannot silently change. The database reference includes the bucket, key, version ID, size, and SHA-256 digest.

**Why:** A manifest is trustworthy only if an object cannot change after validation.

### Decision 7: Upload first, publish second

There is no atomic transaction spanning PostgreSQL and MinIO. The protocol is therefore:

1. upload objects;
2. verify their immutable references and digests;
3. upload the manifest;
4. validate the manifest outside the SQL transaction;
5. lock the job and recheck state;
6. publish the manifest reference in PostgreSQL.

**Why:** If the process crashes before step 6, it leaves an unreferenced object, which is safe. Publishing the database pointer first could leave a visible result whose object does not exist, which is unsafe.

### Decision 8: Keep scheduling simple and measurable

Workers pull work. A `Claim` request contains worker identity, supported job types, and available slots, capped at eight per request. The server first claims eligible fresh or retry jobs. It considers speculation only when no ordinary job is claimable for that request.

**Why:** Pull scheduling naturally respects worker capacity. Prioritizing ordinary jobs stops speculation from consuming capacity while users are waiting for work to start.

**Tradeoff:** Under continuous saturation, speculation may not run. This is intentional and will be measured rather than hidden.

### Decision 9: Retry policy is bounded and stored

A job receives at most five rounds. Round one is the initial execution; rounds two through five are retries. When all attempts in a round are terminal or expired, the job returns to `ready` with an eligible time using exponential backoff:

```text
base delay: 1 second
delays before jitter: 1, 2, 4, 8 seconds
cap: 30 seconds
jitter multiplier: uniformly selected from 0.5 to 1.5
```

The selected eligible time is stored once in the database. It is not recalculated by each server.

**Why:** Bounded retries prevent permanently invalid jobs from cycling forever. Stored jitter avoids synchronized retry bursts and makes each transition stable under replay.

### Decision 10: Concrete lease and checkpoint defaults

- Lease duration: 30 seconds.
- Heartbeat interval: 10 seconds.
- Checkpoint interval: every two completed segments.
- Default maximum attempt runtime: two hours, configurable by job type and copied onto the job at enqueue time.
- Reaper scan interval: two seconds.
- Worker stop checks: on every heartbeat response and between segments.

The heartbeat interval leaves two missed-heartbeat opportunities before normal lease expiration. A heartbeat can extend the lease only up to the attempt's fixed hard deadline.

### Decision 11: Speculation starts conservative

Each retry round permits one primary and at most one speculative attempt. A unique database constraint enforces this even when both servers schedule concurrently.

The initial fixed policy considers speculation only when:

- the primary has run for at least 60 seconds;
- no segment completion has been reported for at least 30 seconds;
- at least four segments remain after the best durable checkpoint;
- a different worker with free capacity asks for work;
- no ordinary job is claimable;
- a global speculation slot is available.

The default deployment has two speculation slots. This is configurable but never inferred independently by each server; the actual slots are database rows.

The later progress-aware policy launches a replacement only when:

```text
estimated replacement completion time
    <= 0.75 * estimated original completion time
```

The estimate includes startup, checkpoint download, and remaining segment work. It falls back to the fixed policy until there are at least 30 successful samples for the relevant job-size bucket.

**Why:** A conservative, deterministic baseline is easier to validate before introducing an estimator.

### Decision 12: Garbage collection is part of the finished project

Objects are never deleted during the early correctness milestones. The final system includes a mark-and-sweep cleanup command:

1. Take a database snapshot of all committed checkpoint, pinned-attempt, input, and winning-result references.
2. Mark the manifests and all segment objects they reference.
3. List unmarked objects in MinIO.
4. Delete only unmarked objects older than 24 hours.

Committed checkpoints are retained for the duration of the benchmark run. Winning manifests and their inputs are retained until the job's configured retention period ends.

**Why:** The 24-hour grace period prevents a collector from deleting a new upload that has not yet been published. Mark-and-sweep is easier to audit than distributed reference counting.

---

## 5. Persistent data model

The exact SQL belongs in versioned migrations, but these records define the design.

### 5.1 `jobs`

One row represents the logical job.

Important fields:

- `job_id`: UUID primary key.
- `queue_name`: logical queue.
- `producer_idempotency_key`: producer-selected key.
- `request_fingerprint`: SHA-256 over a canonical representation of the immutable request.
- `job_type` and `job_version`: select the handler contract.
- immutable input reference and encoding configuration.
- `state`: `ready`, `running`, `succeeded`, or `dead`.
- `next_eligible_at`: when a ready job can be claimed.
- `round`: current retry round, from one to five.
- `best_checkpoint_id`: nullable pointer to the longest committed prefix.
- `winning_attempt_id`: nullable pointer to the winner.
- `result_manifest_ref`: nullable immutable reference.
- timestamps and terminal error summary.

A unique constraint on `(queue_name, producer_idempotency_key)` implements enqueue idempotency. Reusing the key with the same fingerprint returns the original job ID. Reusing it with a different fingerprint returns `ALREADY_EXISTS` with a conflict explanation. Keys are retained for the lifetime of the job in version one.

### 5.2 `attempts`

One row represents one execution lease.

Important fields:

- `attempt_id`: UUID primary key and fencing token.
- `job_id` and `round`.
- `kind`: `primary` or `speculative`.
- `worker_instance_id` and execution host ID.
- `status`: `active`, `succeeded`, `failed`, `expired`, or `superseded`.
- `lease_deadline` and fixed `hard_deadline`.
- `starting_checkpoint_id` and starting prefix length.
- latest monotonic progress and progress timestamp.
- speculation-slot ID when applicable.
- terminal RPC code and response payload for replay.

A unique constraint on `(job_id, round, kind)` permits at most one attempt of each kind per round.

### 5.3 `checkpoints`

Each row describes a complete contiguous prefix.

Important fields:

- `checkpoint_id`: UUID primary key.
- `job_id` and publishing attempt ID.
- completed prefix length.
- immutable manifest reference and digest.
- configuration fingerprint and input version.
- creation timestamp.

A uniqueness constraint on `(publishing_attempt_id, request_id)` makes retransmission stable. The job's best-checkpoint pointer advances only when the new prefix is longer. Equal or shorter valid checkpoints may be recorded for audit but do not move the pointer backward.

### 5.4 `speculation_slots`

This table is seeded with two fixed rows. Each row is either free or points to one active speculative attempt. Acquiring a slot and creating the attempt happen in the same transaction. Ending or expiring the attempt releases it in the job transaction.

### 5.5 Recommended indexes

- Ready work: `(queue_name, next_eligible_at, job_id) WHERE state = 'ready'`.
- Active lease expiry: `(lease_deadline) WHERE status = 'active'`.
- Bounded speculation scan: `(queue_name, updated_at, job_id) WHERE state = 'running'`.
- Attempts by job: `(job_id, round, status)`.
- Checkpoints by job and prefix: `(job_id, completed_prefix DESC)`.

Foreign keys and `CHECK` constraints enforce valid rounds, nonnegative progress, terminal-result consistency, and legal speculation-slot ownership wherever SQL can express the rule.

---

## 6. State machines

A state machine lists the legal states and transitions. This prevents code paths from inventing contradictory behavior.

### 6.1 Job state machine

```text
                  claim primary
   +-------+  ----------------->  +---------+
   | ready |                      | running |
   +-------+  <-----------------  +---------+
                    retry            |    |
                                     |    +---- valid completion ----> +-----------+
                                     |                                 | succeeded |
                                     |                                 +-----------+
                                     |
                                     +---- retry budget exhausted ---> +------+
                                                                         | dead |
                                                                         +------+
```

More precisely, retry exhaustion transitions `running -> dead`; success transitions `running -> succeeded`. Both `succeeded` and `dead` are terminal and can never return to an earlier state.

### 6.2 Attempt state machine

```text
                         completion wins
                    +----------------------> succeeded
                    |
                 active -------------------> failed
                    |
                    +----------------------> expired
                    |
                    +----------------------> superseded
                         another attempt wins
```

Every transition out of `active` is permanent. A terminal attempt can only replay its stored outcome; it cannot mutate the job.

### 6.3 Core invariants

The implementation and tests must preserve these statements at every committed database boundary:

1. A job has at most one winning attempt and one visible result manifest.
2. A terminal job never returns to `ready` or `running`.
3. A job's best checkpoint prefix never decreases.
4. Only an active attempt with `lease_deadline > database_now` may heartbeat, publish a checkpoint, fail, or complete.
5. There is at most one primary and one speculative attempt for a job in a round.
6. Every owned speculation slot refers to exactly one active speculative attempt, and vice versa.
7. A `succeeded` job has a winning attempt and result reference.
8. A `ready` job has no active attempt.
9. A retry round advances at most once after all attempts in the old round become invalid.
10. Every published database object reference identifies an immutable, completely uploaded object.

Each invariant will be backed by a database constraint where possible and by transactional code plus integration tests otherwise.

---

## 7. RPC behavior and transaction boundaries

All mutating RPCs include a client-generated `request_id`. For attempt operations, the attempt ID plus request ID identifies a replay. gRPC automatic retries are disabled for `Claim`; the other mutation RPCs are explicitly idempotent.

### 7.1 `Enqueue`

1. Validate the job type, input reference, segment layout, and configuration.
2. Canonicalize immutable request fields and calculate the request fingerprint.
3. Start a transaction and insert a `ready` job.
4. On idempotency-key conflict, compare fingerprints.
5. Return the job ID only after commit.

If the commit succeeds but the response is lost, repeating the request returns the same job ID.

### 7.2 `Claim`

1. Validate worker identity, supported types, and requested capacity.
2. In a short transaction, select eligible `ready` jobs with `FOR UPDATE SKIP LOCKED`.
3. Recheck eligibility using database time.
4. Create primary attempts, pin each job's current best checkpoint, and change the jobs to `running`.
5. Commit and return the immutable execution descriptions.
6. If no ordinary job was claimable, evaluate a bounded batch of running jobs for speculation.

A lost successful `Claim` response can temporarily waste an attempt. We do not retry `Claim` automatically because doing so could create more leased work than the worker has slots. The unseen attempt expires and normal recovery continues.

### 7.3 `Heartbeat`

1. Lock the job, then the attempt.
2. Obtain fresh database time.
3. Reject a terminal job, non-active attempt, or expired lease and tell the worker to stop.
4. Accept progress only when it is greater than or equal to previously reported progress.
5. Set the lease deadline to the smaller of `now + 30 seconds` and the hard deadline.
6. Commit and return whether execution should continue.

Progress reported by a heartbeat is advisory. Only a published checkpoint is recoverable.

### 7.4 `PublishCheckpoint`

Before the transaction, the server fetches the immutable manifest, verifies its digest and schema, verifies the pinned input/configuration, checks a contiguous ordered prefix, and checks referenced object metadata.

Inside the transaction it:

1. locks the job and attempt;
2. verifies the attempt is active and unexpired;
3. verifies the job is still running;
4. inserts the checkpoint idempotently;
5. advances `best_checkpoint_id` only if the prefix is longer;
6. records the response for replay;
7. commits.

An expired attempt cannot publish even if its files are valid. This is the fencing rule.

### 7.5 `Complete`

Manifest validation happens outside the transaction. The manifest must describe the entire job, match the pinned input and configuration, contain the correct ordered segment count, and reference immutable objects with matching digests.

Inside one transaction the server:

1. locks the job and all attempts in the round;
2. verifies the caller is active and unexpired;
3. sets the caller to `succeeded`;
4. sets the job to `succeeded` and stores the winner and manifest reference;
5. marks other active attempts `superseded`;
6. releases their speculation slots;
7. records the successful response for replay;
8. commits.

A completion from the recorded winner returns success again. A completion from any loser returns a stable superseded response and cannot change the result.

### 7.6 `Fail`

`Fail` records a structured error category. Permanent input/configuration errors make the job dead. Retriable execution errors terminate only that attempt.

If a sibling attempt remains live, the job stays running. If none remains, the transaction advances to the next round with stored backoff or marks the job dead after round five.

### 7.7 `GetJob`

This read-only RPC returns job state, retry round, public progress summary, terminal error, and the result manifest reference after success. It never exposes an uploaded artifact as a result before PostgreSQL has committed that result pointer.

### 7.8 Lease reaper

Both queue servers run the same reaper every two seconds:

1. scan a bounded batch of jobs with apparently expired active attempts;
2. lock each job using `SKIP LOCKED`;
3. lock its attempts in stable order;
4. obtain fresh database time and recheck expiry;
5. mark actually expired attempts and release their slots;
6. leave the job running if a sibling lease is live;
7. otherwise schedule the next round or mark the job dead.

Heartbeat and reaper races are safe because both lock the job first. Whichever transaction obtains the lock first establishes the committed outcome; the second rechecks current state.

---

## 8. Checkpoint and result protocol

### 8.1 Manifest contents

Manifests use a versioned Protobuf schema and contain:

- schema version;
- job ID;
- input object version and digest;
- canonical encoding-configuration fingerprint;
- total expected segment count;
- completed contiguous prefix length;
- ordered segment references, sizes, and SHA-256 digests;
- producing attempt ID for each newly produced artifact;
- manifest creation timestamp for diagnostics only.

The timestamp is not part of correctness decisions.

### 8.2 Producing a checkpoint

For every segment, the worker:

1. writes to a local temporary path;
2. closes the file and calculates its digest;
3. uploads it to an immutable attempt-scoped object key;
4. records the returned version ID;
5. after every two completed segments, creates a full manifest for the contiguous prefix;
6. uploads that immutable manifest;
7. calls `PublishCheckpoint`.

A checkpoint manifest is full rather than incremental: it lists inherited objects as well as newly produced objects. This makes any checkpoint self-contained and easy to validate.

### 8.3 Resuming

At claim time, the queue pins one checkpoint ID in the new attempt. The worker validates that checkpoint and starts with the next segment. It does not silently switch to a newer checkpoint halfway through execution because doing so complicates artifact ownership and reproducibility.

Example: a job has 20 segments. A worker has computed 14 but published a checkpoint through 12. A replacement begins at segment 13. If the replacement wins, its final manifest may reference segments 1-12 produced by the original attempt and segments 13-20 produced by the replacement.

### 8.4 Completing

Uploading every segment is insufficient to finish a job. The worker uploads a complete final manifest and calls `Complete`. Consumers obtain only the manifest reference stored on the successful job row.

This indirection is what makes a race safe: many files may exist, but only one manifest becomes the official result.

---

## 9. Speculative execution

A lease answers "is this worker still allowed to publish?" It does not answer "is this worker fast enough?" A worker can heartbeat normally while making poor progress because of CPU throttling, a slow disk, or an unusually expensive segment.

Speculation starts a second attempt without revoking the first. Both race, and the first valid completion transaction wins.

### 9.1 Fixed policy first

The deterministic fixed policy described in Decision 11 is implemented first. It gives us a correctness baseline and a clear comparison result.

### 9.2 Progress-aware policy second

For the original attempt, the scheduler estimates remaining time using an exponentially weighted average of recent segment durations plus time already spent on the current segment. For a replacement it uses healthy-worker observations in the same job-size bucket, remaining work after the durable checkpoint, startup cost, and checkpoint-read cost.

The estimator is advisory. Database constraints, the per-round limit, and global slots remain the hard safety controls.

### 9.3 Capacity protection

Fresh work is always considered before speculation. Only two speculative leases may be active by default. A speculative attempt must run on a different worker instance and, when possible, a different host.

When one attempt wins, the next heartbeat tells its sibling to stop. Workers also check cancellation between segments and send an interrupt to the FFmpeg process. Metrics record the time between winner commit and actual loser termination because released queue capacity and consumed CPU are not the same thing.

---

## 10. Durability configuration

The demonstration must not weaken storage settings for speed.

For PostgreSQL:

- `fsync = on`;
- `synchronous_commit = on`;
- `full_page_writes = on`;
- a persistent Docker volume is used, never `tmpfs`;
- migrations run before servers accept traffic;
- backups and restore are documented as an operational extension.

For MinIO:

- use a persistent volume;
- enable bucket versioning;
- use conditional object creation;
- store and verify content digests;
- do not expose partially uploaded objects through database references.

Docker Compose restart behavior is useful for demonstration, but restart policies are not a correctness mechanism. Correctness comes from committed database state, immutable storage, leases, and idempotent protocols.

---

## 11. Observability

A distributed system is difficult to debug unless events can be connected across processes.

Every structured log line includes, when applicable:

- job ID;
- attempt ID;
- retry round and attempt kind;
- worker and server instance IDs;
- RPC request ID;
- checkpoint prefix;
- lease deadline;
- state transition and reason.

Prometheus metrics include:

- enqueue, claim, success, failure, expiry, and retry counts;
- active jobs and attempts by state;
- queue wait and total job latency histograms;
- heartbeat and checkpoint latency;
- expiry-to-reclaim delay;
- segments computed and recomputed;
- worker-seconds per completed job;
- checkpoint bytes and upload time;
- speculative attempts, wins, losses, and avoided work;
- winner-to-loser-cancellation delay;
- speculation-slot utilization;
- database transaction latency and lock-wait time.

Metrics use bounded labels. Job and attempt IDs belong in logs and traces, not metric labels, because unbounded labels can exhaust Prometheus memory.

---

## 12. Testing strategy

Correctness tests are more important than a polished happy-path demo.

### 12.1 Unit tests

Unit tests cover:

- request canonicalization and fingerprinting;
- backoff calculation with an injected random source;
- manifest validation;
- checkpoint-prefix rules;
- fixed and progress-aware speculation decisions;
- estimator behavior;
- error classification.

### 12.2 Database integration tests

Run against real PostgreSQL, not an in-memory substitute. Tests invoke both queue-server instances concurrently and check both API results and database invariants.

Required races include:

- two servers claiming the same ready job;
- heartbeat versus reaper at lease expiry;
- two attempts completing together;
- stale completion after retry reclaim;
- primary and speculative checkpoint publication together;
- two servers trying to schedule the next retry round;
- two servers trying to acquire the last speculation slot;
- failure of one attempt while its sibling stays healthy;
- replay after a simulated lost acknowledgment.

### 12.3 End-to-end failure tests

Use real PostgreSQL, MinIO, both servers, and multiple workers. A fault-injection driver performs repeatable actions:

- kill a worker before upload, after upload, and after checkpoint commit;
- kill a queue server before and after database commit;
- pause a worker beyond its lease and then resume it;
- throttle CPU while heartbeats continue;
- temporarily block MinIO access;
- restart all application processes during active jobs;
- submit a corrupt or mismatched manifest;
- force both attempts to finish at nearly the same time;
- lose the response to each mutation RPC and replay it.

After every scenario, an invariant checker queries the database and verifies the rules in section 6.3. Successful video output is compared with a failure-free encode using the expected deterministic validation appropriate for the chosen FFmpeg settings.

### 12.4 Durability tests

Tests must distinguish a process restart from storage loss:

1. enqueue jobs and stop all application processes;
2. restart them with the same volumes;
3. verify job identities, checkpoints, and terminal results;
4. recover an interrupted job from its committed prefix;
5. restore a documented database/object-store backup in a separate optional exercise.

---

## 13. Benchmark and research evaluation

Use a two-by-two experiment so checkpointing and speculation can be evaluated independently:

| Checkpointing | Speculation | Replacement behavior |
|---|---|---|
| Off | Off | Ordinary retries start at segment 1 |
| On | Off | Retries resume from a committed prefix |
| Off | On | Speculative copies start at segment 1 |
| On | On | Speculative copies resume from a committed prefix |

Run these workloads with the same input mix, arrival schedule, random seed, and fault timing:

1. Clean runs at low load and near saturation.
2. Worker death after a repeatable segment boundary.
3. CPU throttling while heartbeats continue.
4. Mixed crashes and slowdowns under bursty arrivals.

Report:

- p50, p95, and p99 completion latency;
- throughput;
- fresh-job queue wait;
- worker-seconds per completed job;
- segments recomputed;
- checkpoint bytes and time;
- expiry-to-reclaim delay;
- speculative-win rate;
- loser-cancellation delay.

Every chart reports sample count and repeated-run variation. Do not present a p99 from a tiny sample. Sweep checkpoint intervals of one, two, and five segments. Compare fixed-threshold and progress-aware speculation separately, after using the fixed policy for the main two-by-two comparison.

The expected conclusion is conditional, not predetermined: checkpoint-based speculation should help sufficiently long, segmentable jobs with occasional stragglers, while it may waste resources for short jobs or systems already near saturation.

---

## 14. Implementation milestones

### Milestone 1: Durable queue core

Build:

- CMake project and versioned Protobuf API;
- SQL migration runner and schema;
- Docker Compose with PostgreSQL and two queue servers;
- producer/worker CLI;
- enqueue, claim, heartbeat, complete, fail, retry, and reaping;
- structured logging and core metrics;
- attempts table and fencing from the beginning.

Exit criteria:

- concurrent claims through both servers never assign the same primary round twice;
- committed jobs survive full application restart;
- killing a worker causes retry after lease expiry;
- lost acknowledgments are replay-safe;
- invariant checker passes all core races.

### Milestone 2: Checkpointed execution

Build:

- MinIO integration and immutable artifact library;
- versioned manifest schema and validator;
- deterministic synthetic segmented handler;
- FFmpeg segmented worker;
- checkpoint publication, pinning, and resume.

Exit criteria:

- kill after checkpointing segment 12 and observe resume at 13;
- kill after uploading but before publishing segment 14 and observe resume at 13;
- reject modified, missing, reordered, or configuration-mismatched artifacts;
- output matches the failure-free reference.

### Milestone 3: Speculation and winner races

Build:

- fixed speculation policy;
- database-backed global slots;
- transactional winner selection;
- loser cancellation and metrics.

Exit criteria:

- throttle a heartbeating worker and start a replacement from its checkpoint;
- force simultaneous completion and publish exactly one winner;
- prove per-round and global speculation limits under two-server races;
- record duplicate work and cancellation latency.

### Milestone 4: Progress-aware scheduling

Build:

- duration sampling and size buckets;
- remaining-time estimators;
- configurable fixed/adaptive/off policy;
- estimator diagnostics.

Exit criteria:

- compare both policies on the same trace;
- fall back safely when fewer than 30 samples exist;
- protect ordinary queue wait under load;
- show why every speculative launch was or was not chosen.

### Milestone 5: Evaluation, cleanup, and demo

Build:

- reproducible benchmark and fault-injection driver;
- Prometheus dashboard;
- safe mark-and-sweep cleanup command;
- final README and one-command demonstration.

Exit criteria:

- one command shows job, attempt, checkpoint, lease, retry, and winner events;
- the two-by-two benchmark reports latency and compute cost;
- cleanup preserves every referenced artifact and removes eligible orphans;
- all fault tests and invariant checks pass repeatedly.

---

## 15. Suggested repository layout

```text
durable_distributed_task_queue/
  CMakeLists.txt
  PROJECT_PLAN.md
  README.md
  compose.yaml
  proto/
    queue/v1/queue.proto
    artifacts/v1/manifest.proto
  migrations/
  src/
    server/
    scheduler/
    storage/
    worker/
    handlers/
    common/
  include/
  tests/
    unit/
    integration/
    end_to_end/
    fault_injection/
  tools/
    cli/
    invariant_checker/
    benchmark/
    garbage_collector/
  config/
  dashboards/
  scripts/
```

Keep state-transition SQL close to the service code that owns it, and give each complex transaction an integration test. Avoid building a generic framework before the video and synthetic handlers work end to end.

---

## 16. Scope control

The following are explicitly outside the core project:

- multi-region operation;
- consensus or a custom replicated log;
- replacing PostgreSQL with a custom database;
- arbitrary workflow DAGs and job dependencies;
- strict global FIFO ordering;
- autoscaling infrastructure;
- production authentication, multi-tenant isolation, and billing;
- exactly-once arbitrary external side effects;
- live migration between object stores.

TLS and authentication should be documented as production requirements, but local Docker Compose may use an isolated development network. Keeping these features out of the core allows the project to finish the difficult correctness and evaluation work.

---

## 17. What makes this a strong project

The project is strong if it does more than demonstrate a queue on the happy path. Its quality comes from five things:

1. **A precise correctness model.** It states exactly what survives, what can repeat, and what has one winner.
2. **Defensible architecture.** PostgreSQL coordinates ownership, MinIO holds immutable data, and no hidden in-memory state is required for recovery.
3. **Adversarial testing.** Crashes, late messages, duplicated requests, and races are expected test inputs.
4. **An original measured question.** Checkpoint-based speculation is compared against restart-from-zero speculation using both latency and wasted compute.
5. **Honest limits.** Single-instance storage is called durable under intact volumes, not falsely advertised as fully highly available.

The final demonstration should make the protocol visible: show attempt IDs, lease deadlines, committed checkpoint offsets, worker failure, replacement starting offset, speculative launch reason, winner selection, loser cancellation, and the final manifest. A reviewer should be able to see both why the system recovered and why its result is correct.

That combination of implementation, explicit invariants, failure testing, and reproducible evaluation turns the repository from a feature demo into a serious distributed-systems project.
