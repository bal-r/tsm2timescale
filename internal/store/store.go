package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bal-r/tsm2timescale/internal/config"
)

// QuarantinedRecord represents an out-of-bounds timestamp sample isolated from wide hypertables.
type QuarantinedRecord struct {
	BucketName  string
	Measurement string
	TagsJSON    []byte
	FieldName   string
	RawNs       int64
	ValueType   string
	ValueText   string
	Reason      string
}

// Store wraps a pgxpool.Pool and target schema for TimescaleDB wide ingestion and verification.
type Store struct {
	Pool   *pgxpool.Pool
	Schema string
}

// Connect establishes a pooled connection to PostgreSQL/TimescaleDB (TCP or Unix socket).
func Connect(ctx context.Context, dbURL string, schema string, maxConns int32) (*Store, error) {
	cleanSchema, err := config.ValidateSchema(schema)
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, fmt.Errorf("parse db URL: %w", err)
	}
	if maxConns < 4 {
		maxConns = 12
	}
	cfg.MaxConns = maxConns
	cfg.MinConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect TimescaleDB: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping TimescaleDB: %w", err)
	}
	return &Store{Pool: pool, Schema: cleanSchema}, nil
}

// Close closes the underlying connection pool.
func (s *Store) Close() {
	if s != nil && s.Pool != nil {
		s.Pool.Close()
	}
}

// tbl returns a sanitized schema-qualified relation name (e.g. "historian"."signals").
func (s *Store) tbl(name string) string {
	return pgx.Identifier{s.Schema, name}.Sanitize()
}
