package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// BucketTarget identifies a single InfluxDB v2 bucket directory to scan, migrate, or verify.
type BucketTarget struct {
	SourceID        string
	Name            string
	RetentionPolicy string
	Description     string
}

// ParseBucketTargets parses "id1=name1,id2=name2" (or "id1" where name defaults to id1)
// into BucketTarget structs. Returns nil, nil when spec is empty so callers can trigger auto-discovery.
func ParseBucketTargets(spec string, retentionPolicy string) ([]BucketTarget, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	rp := strings.TrimSpace(retentionPolicy)
	if rp == "" {
		rp = "autogen"
	}

	parts := strings.Split(spec, ",")
	out := make([]BucketTarget, 0, len(parts))
	seen := make(map[string]bool)
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		var id, name string
		if strings.Contains(p, "=") {
			kv := strings.SplitN(p, "=", 2)
			id = strings.TrimSpace(kv[0])
			name = strings.TrimSpace(kv[1])
		} else {
			id = p
			name = p
		}
		if id == "" || name == "" {
			return nil, fmt.Errorf("invalid bucket target %q (expected <source_bucket_id>=<bucket_name> or <source_bucket_id>)", p)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, BucketTarget{
			SourceID:        id,
			Name:            name,
			RetentionPolicy: rp,
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no bucket targets configured")
	}
	return out, nil
}

// ParseShardFilter parses an optional comma-separated list of shard IDs (e.g. "93,72,39").
func ParseShardFilter(spec string) map[string]bool {
	return ParseStringSet(spec)
}

// ParseStringSet parses a comma-separated list of values into a lookup set (nil if empty).
func ParseStringSet(spec string) map[string]bool {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil
	}
	m := make(map[string]bool)
	for _, s := range strings.Split(spec, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			m[s] = true
		}
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

// ValidBoundsNs computes [minValidNs, maxValidNs) aligned to exact UTC Jan 1 00:00:00 boundaries.
func ValidBoundsNs(minYear, maxYear int) (int64, int64) {
	minT := time.Date(minYear, 1, 1, 0, 0, 0, 0, time.UTC)
	maxT := time.Date(maxYear, 1, 1, 0, 0, 0, 0, time.UTC)
	return minT.UnixNano(), maxT.UnixNano()
}

// EnvOr returns the environment variable value if non-empty, otherwise fallback.
func EnvOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// BucketDataDir returns <engineDir>/data/<sourceID>/<retentionPolicy>.
func BucketDataDir(engineDir, sourceID, retentionPolicy string) string {
	if strings.TrimSpace(retentionPolicy) == "" {
		retentionPolicy = "autogen"
	}
	return filepath.Join(engineDir, "data", sourceID, retentionPolicy)
}

// BucketWALDir returns <engineDir>/wal/<sourceID>.
func BucketWALDir(engineDir, sourceID string) string {
	return filepath.Join(engineDir, "wal", sourceID)
}
