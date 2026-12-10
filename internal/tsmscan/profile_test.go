package tsmscan

import (
	"math"
	"testing"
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
