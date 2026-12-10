package tsmscan

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

func writeTestTSM(t *testing.T, path string, series map[string][]tsm1.Value) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	w, err := tsm1.NewTSMWriter(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("NewTSMWriter: %v", err)
	}
	keys := make([]string, 0, len(series))
	for k := range series {
		keys = append(keys, k)
	}
	// TSMWriter requires keys written in lexicographical order.
	for i := 0; i < len(keys); i++ {
		for j := i + 1; j < len(keys); j++ {
			if keys[j] < keys[i] {
				keys[i], keys[j] = keys[j], keys[i]
			}
		}
	}
	for _, k := range keys {
		if err := w.Write([]byte(k), series[k]); err != nil {
			t.Fatalf("TSMWriter.Write(%s): %v", k, err)
		}
	}
	if err := w.WriteIndex(); err != nil {
		t.Fatalf("TSMWriter.WriteIndex: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("TSMWriter.Close: %v", err)
	}
}

func TestKWayMergeLWWByteDedupAndTombstones(t *testing.T) {
	engineDir := t.TempDir()
	bucketID := "a1b2c3d4e5f60708"
	shardDir := filepath.Join(engineDir, "data", bucketID, "autogen", "70")
	walFile := filepath.Join(engineDir, "wal", bucketID, "autogen", "70", "_00001.wal")
	if err := os.MkdirAll(filepath.Dir(walFile), 0o755); err != nil {
		t.Fatal(err)
	}
	// Empty 0-byte WAL must pass VerifyEmptyWAL.
	if err := os.WriteFile(walFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	key := `opcua-line-1,host=edge-01#!~#Pressure`
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano()

	// File 1 (older generation): 3 points at t+0, t+500ns (same microsecond), t+2000ns.
	f1 := filepath.Join(shardDir, "000000001-000000001.tsm")
	pts1 := []tsm1.Value{
		tsm1.NewFloatValue(base+0, 10.0),
		tsm1.NewFloatValue(base+500, 20.0),
		tsm1.NewFloatValue(base+2000, 30.0),
	}
	writeTestTSM(t, f1, map[string][]tsm1.Value{key: pts1})

	// File 2: exact byte-for-byte duplicate block of File 1 (simulating failed-compaction duplicate files).
	f2 := filepath.Join(shardDir, "000000002-000000001.tsm")
	writeTestTSM(t, f2, map[string][]tsm1.Value{key: pts1})

	// File 3 (newest generation): overwrites base+500ns with 99.5 (LWW conflict), adds base+3000ns & base+4000ns (to be tombstoned).
	f3 := filepath.Join(shardDir, "000000003-000000001.tsm")
	writeTestTSM(t, f3, map[string][]tsm1.Value{
		key: {
			tsm1.NewFloatValue(base+500, 99.5),
			tsm1.NewFloatValue(base+3000, 40.0),
			tsm1.NewFloatValue(base+4000, 50.0),
		},
	})

	// Write a partial-block tombstone on File 3 deleting [base+3800, base+4200] (deletes base+4000ns).
	ts3 := tsm1.NewTombstoner(f3, nil)
	if err := ts3.AddRange([][]byte{[]byte(key)}, base+3800, base+4200); err != nil {
		t.Fatalf("Tombstoner.AddRange: %v", err)
	}
	if err := ts3.Flush(); err != nil {
		t.Fatalf("Tombstoner.Flush: %v", err)
	}

	cat, err := DiscoverBucket(engineDir, bucketID, "press-line-1", "autogen", "", nil)
	if err != nil {
		t.Fatalf("DiscoverBucket: %v", err)
	}
	if len(cat.Signals) != 1 {
		t.Fatalf("expected 1 signal, got %d", len(cat.Signals))
	}

	pool := NewReaderPool(8)
	defer pool.Close()

	dayStart := FloorUTCDay(base)
	dayEndInc := dayStart + int64(24*time.Hour) - 1

	// 1. Scan mode check
	scanStats, err := MergeSignalWindow(pool, cat.Signals[0], dayStart, dayEndInc, ModeScan, false, nil)
	if err != nil {
		t.Fatalf("ModeScan: %v", err)
	}

	// 2. Stream mode check
	var got []SamplePoint
	streamStats, err := MergeSignalWindow(pool, cat.Signals[0], dayStart, dayEndInc, ModeStream, true, func(p SamplePoint) error {
		got = append(got, p)
		return nil
	})
	if err != nil {
		t.Fatalf("ModeStream: %v", err)
	}

	// 3. Pull SignalCursor must match MergeSignalWindow bit-for-bit (including SHA-256).
	cur, err := NewSignalCursor(pool, cat.Signals[0], dayStart, dayEndInc, true)
	if err != nil {
		t.Fatalf("NewSignalCursor: %v", err)
	}
	defer cur.Close()
	var curGot []SamplePoint
	for {
		pt, ok, err := cur.Next()
		if err != nil {
			t.Fatalf("SignalCursor.Next: %v", err)
		}
		if !ok {
			break
		}
		curGot = append(curGot, pt)
	}
	curStats := cur.Stats()

	// Expected raw non-tombstoned points: 3 (f1) + 3 (f2) + 2 (f3 after tombstone on base+4000) = 8
	if streamStats.RawCount != 8 || scanStats.RawCount != 8 || curStats.RawCount != 8 {
		t.Fatalf("expected RawCount=8, got scan=%d stream=%d cur=%d", scanStats.RawCount, streamStats.RawCount, curStats.RawCount)
	}
	// Expected deduplicated points: base+0 (10.0), base+500 (99.5 from f3), base+2000 (30.0), base+3000 (40.0) = 4
	if streamStats.DedupCount != 4 || scanStats.DedupCount != 4 || curStats.DedupCount != 4 || len(got) != 4 || len(curGot) != 4 {
		t.Fatalf("expected DedupCount=4, got scan=%d stream=%d cur=%d", scanStats.DedupCount, streamStats.DedupCount, curStats.DedupCount)
	}
	if streamStats.BlocksDeduped != 1 || curStats.BlocksDeduped != 1 {
		t.Fatalf("expected 1 byte-identical block deduped (f1 vs f2), got stream=%d cur=%d", streamStats.BlocksDeduped, curStats.BlocksDeduped)
	}
	if streamStats.LWWConflicts != 1 || scanStats.LWWConflicts != 1 || curStats.LWWConflicts != 1 {
		t.Fatalf("expected 1 LWW value conflict at base+500, got scan=%d stream=%d cur=%d", scanStats.LWWConflicts, streamStats.LWWConflicts, curStats.LWWConflicts)
	}
	if got[1].TsNs != base+500 || got[1].F64 != 99.5 {
		t.Fatalf("LWW winner mismatch at base+500: got %+v", got[1])
	}
	if streamStats.SHA256 == "" || streamStats.SHA256 != curStats.SHA256 {
		t.Fatalf("SHA256 mismatch between MergeSignalWindow (%q) and SignalCursor (%q)", streamStats.SHA256, curStats.SHA256)
	}
}

func TestCRC32CorruptionAndNonEmptyWALRejected(t *testing.T) {
	engineDir := t.TempDir()
	bucketID := "1122334455667788"
	shardDir := filepath.Join(engineDir, "data", bucketID, "autogen", "93")
	key := `line-inference,model_name=Ensemble#!~#confidence`
	f1 := filepath.Join(shardDir, "000000001-000000001.tsm")
	writeTestTSM(t, f1, map[string][]tsm1.Value{
		key: {tsm1.NewFloatValue(1760000000000000000, 0.98)},
	})

	// Flip 1 bit inside the first TSM data block (after 5-byte magic+version header & 4-byte CRC32 = byte 10).
	raw, err := os.ReadFile(f1)
	if err != nil {
		t.Fatal(err)
	}
	raw[10] ^= 0x01
	if err := os.WriteFile(f1, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	cat, err := DiscoverBucket(engineDir, bucketID, "inference", "autogen", "", nil)
	if err != nil {
		t.Fatalf("DiscoverBucket: %v", err)
	}
	pool := NewReaderPool(4)
	defer pool.Close()

	_, err = MergeSignalWindow(pool, cat.Signals[0], 0, 2000000000000000000, ModeScan, false, nil)
	if err == nil || !strings.Contains(err.Error(), "CRC32 checksum mismatch") {
		t.Fatalf("expected CRC32 checksum mismatch error, got %v", err)
	}

	// Non-empty WAL must fail DiscoverBucket.
	walPath := filepath.Join(engineDir, "wal", bucketID, "autogen", "93", "_00001.wal")
	if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walPath, []byte("unflushed-wal"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := DiscoverBucket(engineDir, bucketID, "inference", "autogen", "", nil); err == nil {
		t.Fatal("expected DiscoverBucket to fail on non-empty WAL")
	}
}
