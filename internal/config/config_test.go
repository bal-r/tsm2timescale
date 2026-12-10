package config

import (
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
