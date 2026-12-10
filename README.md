# tsm2timescale

[![CI](https://github.com/bal-r/tsm2timescale/actions/workflows/ci.yml/badge.svg)](https://github.com/bal-r/tsm2timescale/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/bal-r/tsm2timescale?style=flat)](https://github.com/bal-r/tsm2timescale/releases)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read-only, zero-CGO InfluxDB v2 `.tsm` → TimescaleDB migrator.

Because the official migration path off InfluxDB 2.x is apparently:
1. Run `influxd inspect export-lp` and watch a 400 GB database turn into 4 terabytes of text until your disk catches fire.
2. Pipe that through a Python script that dies somewhere around hour 19.
3. Discover that PostgreSQL's `TIMESTAMPTZ` silently ate your nanoseconds, a single epoch-1970 sensor typo created 56 years of chunks, and your narrow `(ts, signal_id, value)` table is now 6× bigger than InfluxDB ever was.

We got tired of that. So we wrote a single Go binary that reads `.tsm` files straight off disk (`O_RDONLY`, never touching `influxd`), fixes the InfluxDB storage quirks on the fly, and streams binary `PGCOPY` directly into compressed wide TimescaleDB hypertables at **~0.5–0.6 bytes/point all-in** — bit-for-bit lossless, nanoseconds intact.

---

## Quick Start

**1. Stop InfluxDB cleanly** (so the WAL flushes to zero bytes; `tsm2timescale` refuses to run on a dirty WAL).

```bash
# Optional: prove to your future self and your compliance team that we never mutated a single source byte
./scripts/snapshot-influx-hashes.sh /var/lib/influxdbv2/engine > pre-migration.json
```

**2. Build** (zero CGO, no Rust, no `libflux`, cross-compiles anywhere):

```bash
make build          # or make build-windows / make build-linux / make build-darwin
```

**3. Dry-run scan** (read-only discovery, WAL check, ALP/type profiling):

```bash
./dist/tsm2timescale scan \
  --engine-dir /var/lib/influxdbv2/engine \
  --json-out scan.json
```

**4. Migrate** (auto-bootstraps the TimescaleDB schema, auto-discovers non-system buckets):

```bash
./dist/tsm2timescale migrate \
  --engine-dir /var/lib/influxdbv2/engine \
  --db-url "postgresql://postgres:secret@127.0.0.1:5432/historian?sslmode=disable" \
  --disk-guard-path / \
  --min-free-gb 25 \
  --workers 6
```

**5. Verify** (re-reads compressed TimescaleDB chunks + exceptions + dictionaries and SHA-256 checks them against fresh `.tsm` reads):

```bash
./dist/tsm2timescale verify \
  --engine-dir /var/lib/influxdbv2/engine \
  --db-url "postgresql://postgres:secret@127.0.0.1:5432/historian?sslmode=disable" \
  --verify-windows 30 \
  --json-out verify.json
```

That's it. If it crashes halfway through because someone tripped over a power cord, re-run the exact same `migrate` command — completed `(bucket, signal, day)` windows are sealed in `migration_ledger` and skipped automatically.

---

## Useful Flags

| Flag | Default | What it does |
| :--- | :--- | :--- |
| `--engine-dir` | `$INFLUX_ENGINE_DIR` | Read-only path to InfluxDB v2 `engine/` (containing `data/` and `wal/`) |
| `--db-url` | `$TIMESCALE_URL` | PostgreSQL / TimescaleDB DSN (TCP or Unix socket) |
| `--schema` | `historian` | Target schema (created automatically if missing) |
| `--buckets` | *(auto-discover)* | Explicit `<bucket_id>=<name>,...` mapping (skips `_monitoring`/`_tasks` automatically) |
| `--exclude-buckets` | *(none)* | Comma-separated bucket IDs to skip during auto-discovery |
| `--retention-policy` | `autogen` | Subdirectory under `data/<bucket_id>/` |
| `--chunk-interval` | `auto` | `auto` (density-based `1h` / `1d` / `30d`) or explicit `1h`, `6h`, `1d`, `7d`, `30d` |
| `--chunk-overrides` | *(none)* | Per-measurement override, e.g. `press_1khz=1h,events=30d` |
| `--dict-fields` | `Quality` | Field names always dictionary-encoded to `SMALLINT` |
| `--auto-dict-max-cardinality` | `32` | Auto-promote repetitive text fields with `<= N` distinct sampled values to `dict_i16` (`0` disables) |
| `--min-year` / `--max-year` | `2020` / `2035` | Timestamps outside this range go to `quarantined_samples` instead of wrecking your chunk layout |
| `--disk-guard-path` / `--min-free-gb` | `""` / `20` | Hard free-space floor checked before every work unit |
| `--workers` | `6` | Parallel `(measurement, day)` workers |
| `--skip-rollups` | `false` | Skip in-flight `rollup_1m` / `rollup_1h` generation |

---

## Things InfluxDB Does That Will Quietly Ruin Your Migration

If you've operated InfluxDB 2.x on real production workloads for a few years, you've met most of these:

- **Failed-compaction TSM bloat**: Interrupted background compactions (from service restarts, I/O contention, or file locking) leave hundreds of overlapping `%09d-%09d.tsm` files containing byte-identical copies of the same blocks. We've seen 300+ GB of a 400 GB engine directory turn out to be duplicates. `tsm2timescale` collapses identical blocks in `O(1)` after CRC32 + `bytes.Equal` verification without decoding them.
- **`tsm1.FileStore.Open` is not read-only**: It can rename files it thinks are corrupt. We never call it — every file is opened strictly `O_RDONLY` via `tsm1.NewTSMReader`.
- **Overlapping files + `.tombstone` sidecars**: Equal timestamps across files resolve by lexicographically highest filename (`Values.Merge` LWW), and `.tombstone` ranges apply *per file* before merging.
- **Epoch-1970 unit bugs**: Some PLC/script inevitably wrote epoch-milliseconds with nanosecond precision, landing on `1970-01-01T00:29:16Z`. InfluxDB shrugs; TimescaleDB would happily span 56 years of chunks. We quarantine out-of-range rows to `<schema>.quarantined_samples`.
- **Sub-microsecond bursts**: PostgreSQL `TIMESTAMPTZ` is microsecond-resolution. We store `(ts TIMESTAMPTZ, ts_ns SMALLINT)` (`0..999`) so `time_bucket()` still works natively while nanosecond round-tripping stays exact.
- **Naive narrow tables explode disk usage**: Putting InfluxDB points into `(ts, signal_id, value)` repeats the timestamp 200+ times per scan tick and forces Gorilla/XOR onto decimal floats. Wide per-measurement tables + lossless ALP fixed-point integers shrink storage ~6.5× over narrow TimescaleDB.

---

## Technical Internals (for the curious)

If you want to know why it's fast and why the numbers are weird-good, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Short version:

- **Zero-CGO `tsm1` linkage**: Importing `influxdb/v2/tsdb/engine/tsm1` normally drags in `influxdata/flux` and Rust/CGO. We replace `github.com/influxdata/flux` with a tiny compile-only stub (`third_party/fluxstub`). Static binaries for Linux, macOS, and Windows in seconds.
- **Lossless ALP + `float32` + `string_dict` + `value_exceptions`**: Each float signal is sampled across distributed TSM blocks. Exact fixed-point decimals (`scale_pow10 ∈ [0..6]`) store as scaled `BIGINT` (unlocking TimescaleDB delta-of-delta integer compression); exact float32-widened streams store as `REAL`; repetitive status strings store as 2-byte `SMALLINT` via `<schema>.string_dict`. Any outlier that does not round-trip bit-for-bit lands in `<schema>.value_exceptions`, preserving 100% IEEE-754 fidelity.
- **Bounded memory**: `ReaderPool` pins at most 8 `TSMReader` index handles across all workers and streams blocks with 16 KiB `ReadAt` buffers — no multi-gigabyte `mmap` working-set blowups.
- **Lock-free chunk-direct binary `PGCOPY`**: Chunks are pre-created upfront so parallel workers stream 4 MiB zero-alloc `FORMAT binary` buffers straight into disjoint `_timescaledb_internal._hyper_*_chunk` tables. Running `TRUNCATE` + `COPY` in one transaction triggers PostgreSQL's `TABLE_INSERT_SKIP_WAL` fast path when `wal_level = minimal` during initial backfill.
- **1-deep async `compress_chunk` pipelining**: For sub-day chunks (e.g. 1-hour chunks on 1 kHz machines), each worker overlaps compressing the finished chunk with streaming the next chunk, keeping temporary uncompressed disk usage flat.
- **In-flight 1m & 1h rollups**: `rollup_1m` and `rollup_1h` hypertables are aggregated in RAM during the streaming pass — no second scan over billions of rows.

> **Backfill tip**: During initial load on a dedicated target box, setting `wal_level = minimal`, `max_wal_senders = 0`, and `full_page_writes = off` eliminates nearly all WAL I/O. Restore `wal_level = replica`, `full_page_writes = on`, and run `CHECKPOINT; ANALYZE;` before serving production traffic.

---

## Built By

Built by the team behind **[Factory Pilot](https://factory-pilot.ai)** while migrating multi-year high-frequency industrial historian fleets.

MIT License — see [LICENSE](LICENSE).
