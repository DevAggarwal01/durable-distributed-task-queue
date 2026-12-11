#!/usr/bin/env bash
set -euo pipefail
destination="${1:-/tmp/ddtq-minio}"
mkdir -p "$destination"
curl -fL --retry 3 -o "$destination/minio.deb" https://github.com/minio/minio/releases/download/RELEASE.2025-09-07T16-13-09Z/minio_20250907161309.0.0_amd64.deb
echo "eeda08f699f6592d1b868ac8bda864ae2cacdb5ee1b888663366e8c8ff566249  $destination/minio.deb" | sha256sum -c -
dpkg-deb -x "$destination/minio.deb" "$destination/root"
echo "MinIO binary: $destination/root/usr/local/bin/minio"
