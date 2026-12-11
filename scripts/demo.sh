#!/usr/bin/env bash
set -euo pipefail
project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -z "${MINIO_BIN:-}" ]]; then
  if [[ ! -x /tmp/ddtq-minio/root/usr/local/bin/minio ]]; then bash "$project_dir/scripts/fetch_minio.sh"; fi
  export MINIO_BIN=/tmp/ddtq-minio/root/usr/local/bin/minio
fi
bash "$project_dir/scripts/test_local.sh" "${1:-$project_dir/build/dev}"
