# Architecture & Design Notes

This document explains how `tsm2timescale` reads InfluxDB v2 storage files safely, why it avoids narrow EAV schemas, and how it keeps PostgreSQL/TimescaleDB footprints down to ~0.5–0.6 bytes per point without losing a single IEEE-754 bit or nanosecond.

---

## 1. Strictly Read-Only TSM Extraction

InfluxDB v2 stores historical data in `.tsm` (Time-Structured Merge tree) files under `<engine>/data/<bucket_id>/<retention_policy>/<shard_id>/`, with pending writes in `<engine>/wal/<bucket_id>/`.

Key safety invariants enforced by `internal/tsmscan`:

1. **Zero-WAL assertion**: Before scanning any bucket, `VerifyEmptyWAL` asserts every file under `wal/<bucket_id>` is `0` bytes. Quiesce `influxd` cleanly before migrating so nothing is stranded in the WAL.
2. **Never call `tsm1.FileStore.Open`**: In InfluxDB v2's storage engine, `FileStore.Open` can rename or mutate `.tsm` files it considers corrupt. `tsm2timescale` only opens individual files via `os.Open` (`O_RDONLY`) + `tsm1.NewTSMReader`.
3. **Bounded `ReaderPool` + `ReadAt` streaming**: Holding 2 GiB `mmap`s open across hundreds of shard files blows working-set RAM (especially on Windows). `ReaderPool` keeps a small LRU of `TSMReader` handles strictly for short-lived index and tombstone lookups, while block payloads are streamed via sequential 16 KiB read-ahead `ReadAt` buffers.
4. **100% block CRC32 + per-file tombstones**: Every TSM block's IEEE CRC32 checksum is verified on read. Per-file `.tombstone` ranges are applied *before* cross-file merging.
5. **Two-level deduplication & k-way LWW merge**:
   - Failed compactions (especially common on Windows NTFS) leave byte-identical blocks scattered across dozens or hundreds of overlapping `.tsm` files. `SignalCursor` collapses byte-identical lower-priority blocks in `O(1)` after CRC32 + `bytes.Equal` verification without decoding them.
   - Overlapping non-identical blocks are merged via k-way timestamp order where the lexicographically greatest `%09d-%09d.tsm` filename wins on identical nanosecond timestamps (matching InfluxDB's `Values.Merge`).

---

## 2. Why Zero-CGO Works (`third_party/fluxstub`)

Importing `github.com/influxdata/influxdb/v2/tsdb/engine/tsm1` transitively pulls in `github.com/influxdata/flux`, which normally drags in Rust/CGO build dependencies (`libflux`). `tsm2timescale` never executes Flux queries, so `go.mod` replaces `github.com/influxdata/flux` with a minimal compile-only stub in `third_party/fluxstub`. Result: `CGO_ENABLED=0` static binaries that cross-compile cleanly for Linux, macOS, and Windows.

---

## 3. Wide Hypertables + Lossless ALP + Sparse Exceptions

Migrating InfluxDB's tag/field model into a narrow EAV table `(ts, signal_id, value)` repeats timestamps hundreds of times per scan cycle and stores decimals as raw `DOUBLE PRECISION` (which TimescaleDB compresses with Gorilla/XOR). That routinely inflates storage 5–7× over clean TSM.

`tsm2timescale` instead builds:

1. **Wide per-measurement hypertables (`<schema>.m_<bucket>__<measurement>`)**:
   - Co-sampled signals are pivoted into one row per `(series_group_id, ts, ts_ns)` using a straggler-proof lockstep + min-heap join.
   - 200+ co-timestamped channels collapse to **1 timestamp** per scan tick.
2. **Bit-exact ALP fixed-point + `float32` + `dict_i16` profiling**:
   - `ProfileBucketSignals` samples evenly spaced blocks across each signal's files.
   - Float64 decimals that round-trip bit-for-bit (`math.Float64bits(float64(iv)/10^s) == math.Float64bits(fv)`) store as scaled `BIGINT` (`scale_pow10 ∈ [0..6]`), unlocking TimescaleDB's delta-of-delta + Simple8b integer compression.
   - Exact IEEE-754 float32-originated telemetry stores as 4-byte `REAL`.
   - Repetitive status/enum strings (e.g. OPC-UA `Quality` or auto-detected low-cardinality text columns) encode to 2-byte `SMALLINT` via `<schema>.string_dict`.
   - Any float outside its column's scale or float32 precision is written as `NULL` in the wide column and stored verbatim in `<schema>.value_exceptions (signal_id, ts, ts_ns, v_f64)`. Reconstruction is **100% IEEE-754 bit-exact**.
3. **Lossless nanosecond timestamps**:
   - PostgreSQL `TIMESTAMPTZ` has microsecond resolution. Every Unix nanosecond timestamp is split into `ts TIMESTAMPTZ` (`floor(ns / 1000)`) + `ts_ns SMALLINT` (`ns % 1000` in `0..999`), preserving sub-microsecond bursts while keeping native `time_bucket()` ergonomics.
4. **Outlier quarantine**:
   - Timestamps outside `[--min-year, --max-year)` (such as epoch-1970 rows caused by millisecond timestamps accidentally written with nanosecond precision) are routed to `<schema>.quarantined_samples` instead of creating 50-year chunk spans.

---

## 4. High-Throughput PostgreSQL / TimescaleDB Loading

- **Pre-created chunks & lock-free chunk-direct `COPY`**: All target `_timescaledb_internal._hyper_*_chunk` tables are created upfront so parallel workers stream directly into disjoint chunk tables without contending on the parent hypertable.
- **Zero-alloc 4 MiB binary `PGCOPY`**: `internal/store/pgcopy.go` writes PostgreSQL `FORMAT binary` tuples directly into a 4 MiB byte slice with no per-field allocations or `interface{}` boxing.
- **`TABLE_INSERT_SKIP_WAL` optimization**: For resumable unsealed chunks, `TRUNCATE` + `COPY` runs inside the same transaction. When PostgreSQL is temporarily configured with `wal_level = minimal` and `max_wal_senders = 0` during initial backfill, PostgreSQL bypasses WAL writes for the bulk load. (Always restore `wal_level = replica`, `full_page_writes = on`, and run `CHECKPOINT` + `ANALYZE` before putting the instance into production.)
- **1-deep async `compress_chunk` pipelining**: For sub-day chunks (e.g. 1-hour chunks on 1 kHz streams), each worker overlaps the previous hour's `compress_chunk()` with the next hour's binary `COPY`, bounding temporary uncompressed disk usage while nearly doubling wall-clock throughput.
- **In-flight 1-minute & 1-hour rollups**: Pre-aggregated `rollup_1m` and `rollup_1h` hypertables are accumulated in RAM during the TSM streaming pass, avoiding a second pass over billions of rows.

---

## 5. Independent Verification

`tsm2timescale verify` independently checks:
1. `signals.point_count` sum equals `migration_ledger.dedup_count` sum per bucket.
2. `rollup_1m` and `rollup_1h` `sample_count` sums equal the non-text ledger total.
3. 100% of hypertable chunks in the target schema are compressed.
4. Stratified `(signal, day)` windows are re-read from compressed wide hypertables + `value_exceptions` + `string_dict`, reconstructed to exact `(int64 ts_ns, value)` streams, and SHA-256 matched against the canonical digests sealed during TSM extraction.
