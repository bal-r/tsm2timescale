package store

import (
	"strings"
	"testing"
	"time"

	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

func TestMakeWideTableNameAndSanitize(t *testing.T) {
	tbl := MakeWideTableName("press-line-2", "opcua-stations-50-95")
	if tbl != "m_press_line_2__opcua_stations_50_95" {
		t.Fatalf("unexpected table name: %q", tbl)
	}
	if len(tbl) > 63 {
		t.Fatalf("table name exceeds 63 chars: %d", len(tbl))
	}
	long := MakeWideTableName("very-long-bucket-name-exceeding-normal-limits-12345", "extremely-long-measurement-name-with-many-segments-987654321")
	if len(long) > 63 {
		t.Fatalf("truncated table name exceeds 63 chars: %d (%q)", len(long), long)
	}
}

func TestSelectChunkDuration(t *testing.T) {
	dayNs := int64(24 * time.Hour)
	base := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Explicit override wins.
	d := SelectChunkDuration("b1", "fast_plc", nil, ChunkPolicy{
		Overrides: map[string]time.Duration{"fast_plc": time.Hour},
	})
	if d != time.Hour {
		t.Fatalf("expected 1h override, got %v", d)
	}

	// Sparse (< 16 MiB) -> 30 days.
	sparseFile := &tsmscan.FileMeta{ID: 1, SizeBytes: 2 * 1024 * 1024}
	sparseSigs := []*tsmscan.SignalEntry{{
		MinTime: base,
		MaxTime: base + 10*dayNs,
		Files:   []tsmscan.SignalFileRef{{File: sparseFile}},
	}}
	if got := SelectChunkDuration("b1", "sparse", sparseSigs, ChunkPolicy{}); got != 30*24*time.Hour {
		t.Fatalf("expected 30d for sparse measurement, got %v", got)
	}

	// High-rate (> 1.5 GiB/day, >= 50 signals) -> 1 hour.
	heavyFile := &tsmscan.FileMeta{ID: 2, SizeBytes: 20 * 1024 * 1024 * 1024}
	heavySigs := make([]*tsmscan.SignalEntry, 60)
	for i := range heavySigs {
		heavySigs[i] = &tsmscan.SignalEntry{
			MinTime: base,
			MaxTime: base + 5*dayNs,
			Files:   []tsmscan.SignalFileRef{{File: heavyFile}},
		}
	}
	if got := SelectChunkDuration("b1", "press_1khz", heavySigs, ChunkPolicy{}); got != time.Hour {
		t.Fatalf("expected 1h for high-rate measurement, got %v", got)
	}
}

func TestRenderSchemaSQL(t *testing.T) {
	ddl, err := RenderSchemaSQL("telemetry")
	if err != nil {
		t.Fatalf("RenderSchemaSQL: %v", err)
	}
	if strings.Contains(ddl, "{{SCHEMA}}") {
		t.Fatal("rendered DDL still contains {{SCHEMA}} placeholder")
	}
	if !strings.Contains(ddl, "CREATE SCHEMA IF NOT EXISTS telemetry;") {
		t.Fatal("rendered DDL missing expected CREATE SCHEMA telemetry")
	}
}
