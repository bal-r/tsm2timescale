package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseBucketTargets(t *testing.T) {
	targets, err := ParseBucketTargets("a1b2c3d4=press-line-1,e5f60708=autoclave-1", "autogen")
	if err != nil {
		t.Fatalf("ParseBucketTargets: %v", err)
	}
	if len(targets) != 2 {
		t.Fatalf("expected 2 targets, got %d", len(targets))
	}
	if targets[0].SourceID != "a1b2c3d4" || targets[0].Name != "press-line-1" || targets[0].RetentionPolicy != "autogen" {
		t.Fatalf("unexpected target[0]: %+v", targets[0])
	}

	// Single bare ID defaults name to ID.
	bare, err := ParseBucketTargets("deadbeef", "raw_30d")
	if err != nil || len(bare) != 1 || bare[0].Name != "deadbeef" || bare[0].RetentionPolicy != "raw_30d" {
		t.Fatalf("unexpected bare target: %+v err=%v", bare, err)
	}

	// Empty spec returns nil, nil so callers can auto-discover.
	empty, err := ParseBucketTargets("", "autogen")
	if err != nil || empty != nil {
		t.Fatalf("expected (nil, nil) for empty spec, got (%+v, %v)", empty, err)
	}

	// Malformed "=name" must fail.
	if _, err := ParseBucketTargets("=missing-id", "autogen"); err == nil {
		t.Fatal("expected error for missing source bucket ID")
	}
}

func TestDiscoverBucketTargets(t *testing.T) {
	engine := t.TempDir()
	for _, rel := range []string{
		"data/aaaa1111/autogen/10",
		"data/bbbb2222/autogen/20",
		"data/_monitoring/autogen/1",
		"data/cccc3333/autogen", // no shard subdirs -> skipped
	} {
		if err := os.MkdirAll(filepath.Join(engine, rel), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	got, err := DiscoverBucketTargets(engine, "autogen", map[string]bool{"bbbb2222": true})
	if err != nil {
		t.Fatalf("DiscoverBucketTargets: %v", err)
	}
	if len(got) != 1 || got[0].SourceID != "aaaa1111" {
		t.Fatalf("expected only aaaa1111, got %+v", got)
	}
}

func TestSchemaAndChunkParsing(t *testing.T) {
	if s, err := ValidateSchema(""); err != nil || s != "historian" {
		t.Fatalf("expected default historian schema, got %q err=%v", s, err)
	}
	if _, err := ValidateSchema("123bad"); err == nil {
		t.Fatal("expected invalid schema error")
	}
	if d, err := ParseChunkDuration("auto"); err != nil || d != 0 {
		t.Fatalf("expected auto -> 0, got %v err=%v", d, err)
	}
	if d, err := ParseChunkDuration("30d"); err != nil || FormatPGInterval(d) != "30 days" {
		t.Fatalf("expected 30 days, got %v (%q) err=%v", d, FormatPGInterval(d), err)
	}
	if _, err := ParseChunkDuration("5h"); err == nil {
		t.Fatal("expected error for sub-day duration not dividing 24h")
	}
	ov, err := ParseChunkOverrides("high_freq_press=1h,sparse_events=30d")
	if err != nil || ov["high_freq_press"] != 3600e9 || FormatPGInterval(ov["high_freq_press"]) != "1 hour" {
		t.Fatalf("unexpected chunk overrides: %+v err=%v", ov, err)
	}
}


