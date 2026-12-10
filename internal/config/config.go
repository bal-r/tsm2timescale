package config

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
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

// DiscoverBucketTargets scans <engineDir>/data/ for InfluxDB v2 bucket directories that contain
// at least one shard under retentionPolicy (default "autogen"), excluding internal system buckets
// (_monitoring, _tasks) and any IDs listed in excludeIDs.
func DiscoverBucketTargets(engineDir, retentionPolicy string, excludeIDs map[string]bool) ([]BucketTarget, error) {
	rp := strings.TrimSpace(retentionPolicy)
	if rp == "" {
		rp = "autogen"
	}
	dataDir := filepath.Join(engineDir, "data")
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return nil, fmt.Errorf("read InfluxDB engine data dir %q: %w", dataDir, err)
	}

	var targets []BucketTarget
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		id := entry.Name()
		if strings.HasPrefix(id, "_") || excludeIDs[id] {
			continue
		}
		rpDir := filepath.Join(dataDir, id, rp)
		info, err := os.Stat(rpDir)
		if err != nil || !info.IsDir() {
			continue
		}
		// Only include buckets that actually have at least one shard directory.
		shards, err := os.ReadDir(rpDir)
		if err != nil {
			continue
		}
		hasShard := false
		for _, sh := range shards {
			if sh.IsDir() {
				hasShard = true
				break
			}
		}
		if !hasShard {
			continue
		}
		targets = append(targets, BucketTarget{
			SourceID:        id,
			Name:            id,
			RetentionPolicy: rp,
		})
	}
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].SourceID < targets[j].SourceID
	})
	if len(targets) == 0 {
		return nil, fmt.Errorf("no InfluxDB v2 buckets with retention policy %q found under %q", rp, dataDir)
	}
	return targets, nil
}

var pgIdentRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// ValidateSchema validates a PostgreSQL schema identifier (lowercase alphanumeric + underscore, <= 63 chars).
func ValidateSchema(schema string) (string, error) {
	s := strings.TrimSpace(strings.ToLower(schema))
	if s == "" {
		return "historian", nil
	}
	if !pgIdentRE.MatchString(s) {
		return "", fmt.Errorf("invalid PostgreSQL schema name %q (must match ^[a-z][a-z0-9_]{0,62}$)", schema)
	}
	return s, nil
}

// ParseChunkDuration parses human-friendly TimescaleDB chunk intervals such as "1h", "6h", "1d", "7d", "30d",
// or "auto" (which returns 0, nil).
func ParseChunkDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(strings.ToLower(raw))
	if s == "" || s == "auto" {
		return 0, nil
	}
	if strings.HasSuffix(s, "d") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("invalid day chunk duration %q", raw)
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < time.Hour {
		return 0, fmt.Errorf("invalid chunk duration %q (use 'auto', '1h', '6h', '1d', '7d', '30d', etc.)", raw)
	}
	if d < 24*time.Hour && (24*time.Hour)%d != 0 {
		return 0, fmt.Errorf("sub-day chunk duration %q must evenly divide 24h", raw)
	}
	return d, nil
}

// ParseChunkOverrides parses "measurementA=1h,bucket/measurementB=30d" into a lookup map.
func ParseChunkOverrides(spec string) (map[string]time.Duration, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	out := make(map[string]time.Duration)
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" {
			return nil, fmt.Errorf("invalid chunk override %q (expected <measurement>=<duration>)", part)
		}
		dur, err := ParseChunkDuration(kv[1])
		if err != nil || dur <= 0 {
			return nil, fmt.Errorf("invalid chunk override %q: %w", part, err)
		}
		out[strings.TrimSpace(kv[0])] = dur
	}
	return out, nil
}

// FormatPGInterval formats a chunk duration into a PostgreSQL INTERVAL literal (e.g. "1 hour", "1 day", "30 days").
func FormatPGInterval(d time.Duration) string {
	if d <= 0 {
		return "1 day"
	}
	if d%(24*time.Hour) == 0 {
		days := int(d / (24 * time.Hour))
		if days == 1 {
			return "1 day"
		}
		return fmt.Sprintf("%d days", days)
	}
	hours := int(d / time.Hour)
	if hours == 1 {
		return "1 hour"
	}
	return fmt.Sprintf("%d hours", hours)
}


