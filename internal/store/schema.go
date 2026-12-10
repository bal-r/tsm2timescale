package store

import (
	"context"
	_ "embed"
	"fmt"
	"strings"

	"github.com/bal-r/tsm2timescale/internal/config"
)

//go:embed schema.sql
var rawSchemaSQL string

// RenderSchemaSQL returns the idempotent TimescaleDB bootstrap DDL rendered for schema.
func RenderSchemaSQL(schema string) (string, error) {
	clean, err := config.ValidateSchema(schema)
	if err != nil {
		return "", err
	}
	return strings.ReplaceAll(rawSchemaSQL, "{{SCHEMA}}", clean), nil
}

// EnsureSchema idempotently initializes the target schema, TimescaleDB extension,
// catalog tables, rollup hypertables, and wide-table provisioning helper.
func (s *Store) EnsureSchema(ctx context.Context) error {
	ddl, err := RenderSchemaSQL(s.Schema)
	if err != nil {
		return err
	}
	if _, err := s.Pool.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("bootstrap schema %q: %w", s.Schema, err)
	}
	return nil
}
