#!/usr/bin/env bash
# Disposable real PostgreSQL; no Docker daemon or administrator rights required.
set -euo pipefail
project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
build_dir="${1:-$project_dir/build/dev}"
postgres_bin="${POSTGRES_BIN:-/usr/lib/postgresql/16/bin}"
test_dir="$(mktemp -d /tmp/ddtq-test.XXXXXXXX)"
cleanup() {
  if [[ -n "${minio_pid:-}" ]]; then kill "$minio_pid" 2>/dev/null || true; wait "$minio_pid" 2>/dev/null || true; fi
  "$postgres_bin/pg_ctl" -D "$test_dir/data" -m immediate stop >/dev/null 2>&1 || true
  echo "Test data and logs retained at $test_dir"
}
trap cleanup EXIT
"$postgres_bin/initdb" -D "$test_dir/data" --auth=trust --no-locale -E UTF8 >"$test_dir/init.log"
"$postgres_bin/pg_ctl" -D "$test_dir/data" -l "$test_dir/postgres.log" \
  -o "-k $test_dir -c listen_addresses='' -c fsync=on -c synchronous_commit=on -c full_page_writes=on" start
export DATABASE_URL="host=$test_dir dbname=postgres connect_timeout=3 options='-c statement_timeout=10000 -c lock_timeout=5000'"
export DDTQ_TEST_DATABASE_URL="$DATABASE_URL"
if [[ -n "${MINIO_BIN:-}" ]]; then
  export S3_ENDPOINT="http://127.0.0.1:${DDTQ_S3_PORT:-19000}" S3_BUCKET=queue
  export S3_ACCESS_KEY=ddtq-local S3_SECRET_KEY=ddtq-local-secret
  export DDTQ_S3_TEST=true
  MINIO_ROOT_USER="$S3_ACCESS_KEY" MINIO_ROOT_PASSWORD="$S3_SECRET_KEY" "$MINIO_BIN" server "$test_dir/objects" \
    --address "127.0.0.1:${DDTQ_S3_PORT:-19000}" --console-address "127.0.0.1:${DDTQ_CONSOLE_PORT:-19001}" >"$test_dir/minio.log" 2>&1 &
  minio_pid=$!
  for retry in {1..100}; do if /usr/bin/curl -fsS "$S3_ENDPOINT/minio/health/ready" >/dev/null 2>&1; then break; fi; sleep 0.1; done
  "$build_dir/queue_artifacts" --action init
fi
cd "$project_dir"
"$build_dir/queue_migrate"
# Re-running migrations must be harmless.
"$build_dir/queue_migrate"
ctest --test-dir "$build_dir" --output-on-failure
python3 "$project_dir/tests/e2e.py" "$build_dir"
if [[ -n "${MINIO_BIN:-}" ]]; then
  python3 "$project_dir/tests/scenarios.py" "$build_dir"
  if [[ "${DDTQ_BENCHMARK:-false}" = true ]]; then
    extra_flags=();if [[ "${DDTQ_BENCHMARK_ADAPTIVE:-false}" = true ]]; then extra_flags+=(--adaptive);fi
    python3 tools/benchmark.py "$build_dir" --jobs "${DDTQ_BENCHMARK_JOBS:-4}" --repeats "${DDTQ_BENCHMARK_REPEATS:-1}" \
      --intervals "${DDTQ_BENCHMARK_INTERVALS:-2}" --workloads "${DDTQ_BENCHMARK_WORKLOADS:-clean_low,clean_saturated,kill,slow,mixed}" \
      --output "${DDTQ_BENCHMARK_OUTPUT:-$project_dir/results/smoke.json}" "${extra_flags[@]}"
  fi
fi
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f tools/check_invariants.sql
if [[ -n "${MINIO_BIN:-}" ]]; then
  # Stop and restart the same object-storage data directory, then read every winning manifest.
  kill "$minio_pid"; wait "$minio_pid" || true
  MINIO_ROOT_USER="$S3_ACCESS_KEY" MINIO_ROOT_PASSWORD="$S3_SECRET_KEY" "$MINIO_BIN" server "$test_dir/objects" \
    --address "127.0.0.1:${DDTQ_S3_PORT:-19000}" --console-address "127.0.0.1:${DDTQ_CONSOLE_PORT:-19001}" >>"$test_dir/minio.log" 2>&1 &
  minio_pid=$!
  for retry in {1..100}; do if /usr/bin/curl -fsS "$S3_ENDPOINT/minio/health/ready" >/dev/null 2>&1; then break; fi; sleep 0.1; done
  while IFS= read -r reference; do "$build_dir/queue_artifacts" --action verify --ref "$reference" >/dev/null; done < <(psql "$DATABASE_URL" -XAt -c "SELECT result FROM jobs WHERE state='succeeded' AND job_type<>'legacy'")
  echo "MinIO restart preserved every winning manifest"
fi
before_restart="$(psql "$DATABASE_URL" -XAt -c "SELECT count(*) FROM jobs WHERE state='succeeded'")"
"$postgres_bin/pg_ctl" -D "$test_dir/data" -m immediate stop
"$postgres_bin/pg_ctl" -D "$test_dir/data" -l "$test_dir/postgres.log" \
  -o "-k $test_dir -c listen_addresses='' -c fsync=on -c synchronous_commit=on -c full_page_writes=on" start
after_restart="$(psql "$DATABASE_URL" -XAt -c "SELECT count(*) FROM jobs WHERE state='succeeded'")"
test "$before_restart" = "$after_restart"
echo "PostgreSQL crash recovery preserved $after_restart successful jobs"
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f tools/check_invariants.sql
