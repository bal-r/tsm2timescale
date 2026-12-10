package tsmscan

import (
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

func TestTryEncodeALPAndF32BitExact(t *testing.T) {
	// Exact 3-decimal sensor values must round-trip bit-for-bit at scale_pow10 = 3.
	cases := []float64{1974.493, 1974.369, -256.468, -296.093, 0.0, -0.0, 12345.0}
	for _, v := range cases {
		iv, ok := TryEncodeALP(v, 3)
		if !ok {
			t.Fatalf("expected TryEncodeALP(%.17g, 3) to succeed", v)
		}
		got := float64(iv) / Pow10Table[3]
		if v == 0 {
			if got != 0 {
				t.Fatalf("expected 0, got %v", got)
			}
		} else if math.Float64bits(got) != math.Float64bits(v) {
			t.Fatalf("bit mismatch for %.17g: got %.17g", v, got)
		}
	}

	// Non-decimal value must fail ALP scale 3 (triggering sparse exception fallback).
	if _, ok := TryEncodeALP(math.Pi, 3); ok {
		t.Fatalf("expected math.Pi to fail ALP scale 3")
	}

	// Float32-widened telemetry must round-trip bit-for-bit in TryEncodeF32.
	f32Val := float64(float32(26.6))
	f32, ok := TryEncodeF32(f32Val)
	if !ok || math.Float64bits(float64(f32)) != math.Float64bits(f32Val) {
		t.Fatalf("expected float32(26.6) to round-trip bit-for-bit")
	}
}

func TestAutoDictTextProfiling(t *testing.T) {
	engineDir := t.TempDir()
	bucketID := "cafebabe00001111"
	f1 := filepath.Join(engineDir, "data", bucketID, "autogen", "1", "000000001-000000001.tsm")

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	statusVals := make([]tsm1.Value, 0, 100)
	serialVals := make([]tsm1.Value, 0, 100)
	statuses := []string{"The operation succeeded. StatusGood (0x0)", "StatusUncertain (0x40000000)"}
	for i := 0; i < 100; i++ {
		ts := base + int64(i)*1_000_000
		statusVals = append(statusVals, tsm1.NewStringValue(ts, statuses[i%2]))
		serialVals = append(serialVals, tsm1.NewStringValue(ts, fmt.Sprintf("PART-2026-%08d", i)))
	}

	writeTestTSM(t, f1, map[string][]tsm1.Value{
		"plc_line,host=edge#!~#machine_state": statusVals,
		"plc_line,host=edge#!~#part_serial":   serialVals,
	})

	cat, err := DiscoverBucket(engineDir, bucketID, "plant-1", "autogen", "", nil)
	if err != nil {
		t.Fatalf("DiscoverBucket: %v", err)
	}
	if err := ProfileBucketSignals(cat, DefaultProfileOptions(2)); err != nil {
		t.Fatalf("ProfileBucketSignals: %v", err)
	}

	for _, sig := range cat.Signals {
		switch sig.Parsed.FieldName {
		case "machine_state":
			if sig.Profile.StorageType != StorageDictI16 || !sig.Profile.IsDict {
				t.Fatalf("expected machine_state -> dict_i16, got %+v", sig.Profile)
			}
		case "part_serial":
			if sig.Profile.StorageType != StorageText || sig.Profile.IsDict {
				t.Fatalf("expected high-cardinality part_serial -> text, got %+v", sig.Profile)
			}
		}
	}
}

