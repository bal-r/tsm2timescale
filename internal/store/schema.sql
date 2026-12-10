-- =============================================================================
-- tsm2timescale — Self-Bootstrapping Wide + ALP TimescaleDB Schema
-- Target: PostgreSQL 15+ with TimescaleDB 2.15+ (tested on PG 17 + TSDB 2.32)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS {{SCHEMA}};

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb'
  ) THEN
    CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
  END IF;
END;
$$;

-- 1. Source Buckets, Wide Measurement Registry & Low-Cardinality String Dictionary
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.buckets (
  id               SERIAL      PRIMARY KEY,
  source_bucket_id TEXT,
  name             TEXT        NOT NULL UNIQUE CHECK (btrim(name) <> ''),
  org_name         TEXT,
  description      TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_{{SCHEMA}}_buckets_source_id
  ON {{SCHEMA}}.buckets (source_bucket_id)
  WHERE source_bucket_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS {{SCHEMA}}.measurements (
  measurement_id INTEGER     GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  bucket_id      INTEGER     NOT NULL REFERENCES {{SCHEMA}}.buckets(id) ON DELETE CASCADE,
  name           TEXT        NOT NULL CHECK (btrim(name) <> ''),
  table_name     TEXT        NOT NULL UNIQUE CHECK (table_name ~ '^[a-z][a-z0-9_]{1,62}$'),
  chunk_interval INTERVAL    NOT NULL DEFAULT INTERVAL '1 day',
  row_count      BIGINT      NOT NULL DEFAULT 0,
  first_ts       TIMESTAMPTZ,
  last_ts        TIMESTAMPTZ,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT {{SCHEMA}}_measurements_bucket_name_unique UNIQUE (bucket_id, name)
);

CREATE TABLE IF NOT EXISTS {{SCHEMA}}.string_dict (
  code  SMALLINT PRIMARY KEY,
  label TEXT     NOT NULL UNIQUE
);

-- 2. Signal Catalog (InfluxDB Series+Field -> Wide Hypertable Column + ALP Scale)
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.signals (
  signal_id       INTEGER          GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  bucket_id       INTEGER          NOT NULL REFERENCES {{SCHEMA}}.buckets(id) ON DELETE CASCADE,
  measurement_id  INTEGER          REFERENCES {{SCHEMA}}.measurements(measurement_id) ON DELETE CASCADE,
  series_group_id INTEGER          NOT NULL DEFAULT 0,
  series_key      BYTEA            NOT NULL,
  measurement     TEXT             NOT NULL CHECK (btrim(measurement) <> ''),
  tags            JSONB            NOT NULL DEFAULT '{}'::jsonb,
  field_name      TEXT             NOT NULL CHECK (btrim(field_name) <> ''),
  value_type      TEXT             NOT NULL CHECK (value_type IN ('f64', 'i64', 'bool', 'text')),
  column_name     TEXT             CHECK (column_name IS NULL OR column_name ~ '^[a-z][a-z0-9_]{0,62}$'),
  storage_type    TEXT             NOT NULL DEFAULT 'f64'
                                   CHECK (storage_type IN ('f64', 'f32', 'i64', 'i32', 'i16', 'bool', 'text', 'dict_i16')),
  scale_pow10     SMALLINT         NOT NULL DEFAULT 0 CHECK (scale_pow10 BETWEEN 0 AND 9),
  is_dict         BOOLEAN          NOT NULL DEFAULT false,
  point_count     BIGINT           NOT NULL DEFAULT 0,
  first_ts        TIMESTAMPTZ,
  first_ts_ns     SMALLINT         NOT NULL DEFAULT 0 CHECK (first_ts_ns BETWEEN 0 AND 999),
  last_ts         TIMESTAMPTZ,
  last_ts_ns      SMALLINT         NOT NULL DEFAULT 0 CHECK (last_ts_ns BETWEEN 0 AND 999),
  last_f64        DOUBLE PRECISION,
  last_i64        BIGINT,
  last_bool       BOOLEAN,
  last_text       TEXT,
  CONSTRAINT {{SCHEMA}}_signals_bucket_series_type_unique
    UNIQUE (bucket_id, series_key, value_type)
);

CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_signals_tags_gin
  ON {{SCHEMA}}.signals USING gin (tags);
CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_signals_bucket_meas_field
  ON {{SCHEMA}}.signals (bucket_id, measurement, field_name);
CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_signals_meas_col
  ON {{SCHEMA}}.signals (measurement_id, series_group_id, column_name);

-- 3. Sparse Bit-Exact ALP / float32 Exception Overlay
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.value_exceptions (
  signal_id INTEGER          NOT NULL REFERENCES {{SCHEMA}}.signals(signal_id) ON DELETE CASCADE,
  ts        TIMESTAMPTZ      NOT NULL,
  ts_ns     SMALLINT         NOT NULL DEFAULT 0 CHECK (ts_ns BETWEEN 0 AND 999),
  v_f64     DOUBLE PRECISION NOT NULL,
  PRIMARY KEY (signal_id, ts, ts_ns)
);

-- 4. Quarantined Out-of-Bounds Timestamps & Resumable Migration Ledger
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.quarantined_samples (
  id          BIGSERIAL   PRIMARY KEY,
  bucket_name TEXT        NOT NULL,
  measurement TEXT        NOT NULL,
  tags        JSONB       NOT NULL DEFAULT '{}'::jsonb,
  field_name  TEXT        NOT NULL,
  raw_ns      BIGINT      NOT NULL,
  value_type  TEXT        NOT NULL,
  value_text  TEXT,
  reason      TEXT        NOT NULL,
  detected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_quarantined_bucket_meas
  ON {{SCHEMA}}.quarantined_samples (bucket_name, measurement, detected_at DESC);

CREATE TABLE IF NOT EXISTS {{SCHEMA}}.migration_ledger (
  bucket_name   TEXT        NOT NULL,
  day_start     TIMESTAMPTZ NOT NULL,
  signal_id     INTEGER     NOT NULL,
  raw_count     BIGINT      NOT NULL DEFAULT 0,
  dedup_count   BIGINT      NOT NULL DEFAULT 0,
  lww_conflicts BIGINT      NOT NULL DEFAULT 0,
  min_ns        BIGINT,
  max_ns        BIGINT,
  sha256        TEXT,
  chunk_name    TEXT,
  sealed        BOOLEAN     NOT NULL DEFAULT false,
  completed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (bucket_name, day_start, signal_id)
);

CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_migration_ledger_day
  ON {{SCHEMA}}.migration_ledger (bucket_name, day_start, sealed);
CREATE INDEX IF NOT EXISTS idx_{{SCHEMA}}_migration_ledger_signal
  ON {{SCHEMA}}.migration_ledger (signal_id, day_start);

-- 5. Unified 1-Minute & 1-Hour Pre-Aggregated Rollup Hypertables
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.rollup_1m (
  bucket       TIMESTAMPTZ      NOT NULL,
  signal_id    INTEGER          NOT NULL,
  sample_count BIGINT           NOT NULL DEFAULT 0,
  min_ts       TIMESTAMPTZ,
  max_ts       TIMESTAMPTZ,
  avg_val      DOUBLE PRECISION,
  min_val      DOUBLE PRECISION,
  max_val      DOUBLE PRECISION,
  sum_val      DOUBLE PRECISION,
  first_val    DOUBLE PRECISION,
  last_val     DOUBLE PRECISION,
  true_count   BIGINT           NOT NULL DEFAULT 0,
  false_count  BIGINT           NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS {{SCHEMA}}.rollup_1h (
  bucket       TIMESTAMPTZ      NOT NULL,
  signal_id    INTEGER          NOT NULL,
  sample_count BIGINT           NOT NULL DEFAULT 0,
  min_ts       TIMESTAMPTZ,
  max_ts       TIMESTAMPTZ,
  avg_val      DOUBLE PRECISION,
  min_val      DOUBLE PRECISION,
  max_val      DOUBLE PRECISION,
  sum_val      DOUBLE PRECISION,
  first_val    DOUBLE PRECISION,
  last_val     DOUBLE PRECISION,
  true_count   BIGINT           NOT NULL DEFAULT 0,
  false_count  BIGINT           NOT NULL DEFAULT 0
);

DO $$
DECLARE
  v_r1m_compressed BOOLEAN;
  v_r1h_compressed BOOLEAN;
BEGIN
  IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
    PERFORM create_hypertable(
      '{{SCHEMA}}.rollup_1m',
      'bucket',
      chunk_time_interval    => INTERVAL '30 days',
      create_default_indexes => FALSE,
      if_not_exists          => TRUE
    );
    PERFORM create_hypertable(
      '{{SCHEMA}}.rollup_1h',
      'bucket',
      chunk_time_interval    => INTERVAL '90 days',
      create_default_indexes => FALSE,
      if_not_exists          => TRUE
    );

    SELECT h.compression_enabled
    INTO v_r1m_compressed
    FROM timescaledb_information.hypertables h
    WHERE h.hypertable_schema = '{{SCHEMA}}' AND h.hypertable_name = 'rollup_1m';

    IF COALESCE(v_r1m_compressed, FALSE) = FALSE THEN
      EXECUTE $sql$
        ALTER TABLE {{SCHEMA}}.rollup_1m SET (
          timescaledb.compress,
          timescaledb.compress_segmentby = 'signal_id',
          timescaledb.compress_orderby = 'bucket ASC'
        )
      $sql$;
    END IF;

    SELECT h.compression_enabled
    INTO v_r1h_compressed
    FROM timescaledb_information.hypertables h
    WHERE h.hypertable_schema = '{{SCHEMA}}' AND h.hypertable_name = 'rollup_1h';

    IF COALESCE(v_r1h_compressed, FALSE) = FALSE THEN
      EXECUTE $sql$
        ALTER TABLE {{SCHEMA}}.rollup_1h SET (
          timescaledb.compress,
          timescaledb.compress_segmentby = 'signal_id',
          timescaledb.compress_orderby = 'bucket ASC'
        )
      $sql$;
    END IF;
  END IF;
END;
$$;

CREATE UNIQUE INDEX IF NOT EXISTS idx_{{SCHEMA}}_rollup_1m_sig_bucket
  ON {{SCHEMA}}.rollup_1m (signal_id, bucket DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_{{SCHEMA}}_rollup_1h_sig_bucket
  ON {{SCHEMA}}.rollup_1h (signal_id, bucket DESC);

-- 6. Helper: Provision a Wide Measurement Hypertable Idempotently
CREATE OR REPLACE FUNCTION {{SCHEMA}}.ensure_measurement_table(
  p_bucket_id      INTEGER,
  p_measurement    TEXT,
  p_table_name     TEXT,
  p_chunk_interval INTERVAL DEFAULT INTERVAL '1 day'
) RETURNS INTEGER
LANGUAGE plpgsql
AS $$
DECLARE
  v_measurement_id INTEGER;
  v_has_tsdb       BOOLEAN;
  v_compressed     BOOLEAN;
BEGIN
  IF p_table_name !~ '^[a-z][a-z0-9_]{1,62}$' THEN
    RAISE EXCEPTION 'Invalid wide measurement table_name: %', p_table_name;
  END IF;

  INSERT INTO {{SCHEMA}}.measurements (bucket_id, name, table_name, chunk_interval)
  VALUES (p_bucket_id, p_measurement, p_table_name, p_chunk_interval)
  ON CONFLICT (bucket_id, name) DO UPDATE
    SET chunk_interval = EXCLUDED.chunk_interval
  RETURNING measurement_id INTO v_measurement_id;

  EXECUTE format(
    'CREATE TABLE IF NOT EXISTS {{SCHEMA}}.%I (
       ts              TIMESTAMPTZ NOT NULL,
       ts_ns           SMALLINT    NOT NULL DEFAULT 0,
       series_group_id INTEGER     NOT NULL DEFAULT 0
     )',
    p_table_name
  );

  SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')
  INTO v_has_tsdb;

  IF v_has_tsdb THEN
    PERFORM create_hypertable(
      format('{{SCHEMA}}.%I', p_table_name),
      'ts',
      chunk_time_interval    => p_chunk_interval,
      create_default_indexes => FALSE,
      if_not_exists          => TRUE
    );

    SELECT h.compression_enabled
    INTO v_compressed
    FROM timescaledb_information.hypertables h
    WHERE h.hypertable_schema = '{{SCHEMA}}'
      AND h.hypertable_name = p_table_name;

    IF COALESCE(v_compressed, FALSE) = FALSE THEN
      EXECUTE format(
        'ALTER TABLE {{SCHEMA}}.%I SET (
           timescaledb.compress,
           timescaledb.compress_segmentby = ''series_group_id'',
           timescaledb.compress_orderby = ''ts ASC, ts_ns ASC''
         )',
        p_table_name
      );
    END IF;
  END IF;

  RETURN v_measurement_id;
END;
$$;
