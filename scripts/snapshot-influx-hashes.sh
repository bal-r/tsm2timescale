#!/usr/bin/env bash
# Records a read-only file inventory (file count, exact byte total, WAL bytes,
# manifest SHA-256) for an InfluxDB v2 engine directory before/after migration.
set -euo pipefail

ENGINE_DIR="${1:-/var/lib/influxdbv2/engine}"

if [[ ! -d "$ENGINE_DIR" ]]; then
  echo "error: engine directory not found: $ENGINE_DIR" >&2
  exit 1
fi

SHA_CMD="sha256sum"
if ! command -v sha256sum >/dev/null 2>&1; then
  SHA_CMD="shasum -a 256"
fi

python3 - "$ENGINE_DIR" <<'PY'
import hashlib, json, os, sys
from datetime import datetime, timezone

engine_dir = os.path.abspath(sys.argv[1])
files = []
wal_dir = os.path.join(engine_dir, "wal")
wal_files = 0
wal_bytes = 0

for root, _, filenames in os.walk(engine_dir):
    for fn in filenames:
        full = os.path.join(root, fn)
        st = os.stat(full)
        files.append((full, st.st_size, st.st_mtime_ns))
        if full.startswith(wal_dir + os.sep):
            wal_files += 1
            wal_bytes += st.st_size

files.sort(key=lambda x: x[0])
h = hashlib.sha256()
total_bytes = 0
for full, sz, mtime_ns in files:
    total_bytes += sz
    h.update(f"{full}|{sz}|{mtime_ns}\n".encode("utf-8"))

print(json.dumps({
    "captured_at_utc": datetime.now(timezone.utc).isoformat(),
    "engine_dir": engine_dir,
    "total_file_count": len(files),
    "total_size_bytes": total_bytes,
    "wal_file_count": wal_files,
    "wal_total_bytes": wal_bytes,
    "inventory_manifest_sha256": h.hexdigest(),
}, indent=2))
PY
