package tsmscan

import (
	"testing"
	"time"

	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

func TestSplitJoinUnixNano(t *testing.T) {
	baseNs := time.Date(2026, 5, 13, 7, 53, 12, 123456789, time.UTC).UnixNano()
	cases := []int64{
		baseNs,
		baseNs + 1593, // Sub-millisecond burst spacing
		baseNs + 1,    // 1 ns delta within same microsecond
		0,
		999,
		-1,
		-999,
		-1001,
		1756000000000, // Epoch-ms accidentally written as ns (1970-01-01T00:29:16Z)
	}
	for _, ns := range cases {
		ts, rem := SplitUnixNano(ns)
		if rem < 0 || rem > 999 {
			t.Fatalf("ns=%d produced out-of-range remainder %d", ns, rem)
		}
		got := JoinUnixNano(ts, rem)
		if got != ns {
			t.Fatalf("round-trip failed for %d: got %d (ts=%s rem=%d)", ns, got, ts.Format(time.RFC3339Nano), rem)
		}
	}
}

func TestParseCompositeKeyEscapedTags(t *testing.T) {
	rawKey := []byte(`opcua-autoclave-1,host=plc-edge-01,id=ns\=3;s\="Exchange"."Temp_Zone_1"#!~#Temp_Zone_1`)
	pk, err := ParseCompositeKey(rawKey, tsm1.BlockFloat64)
	if err != nil {
		t.Fatalf("ParseCompositeKey: %v", err)
	}
	if pk.Measurement != "opcua-autoclave-1" {
		t.Fatalf("unexpected measurement %q", pk.Measurement)
	}
	if pk.FieldName != "Temp_Zone_1" {
		t.Fatalf("unexpected field %q", pk.FieldName)
	}
	if pk.Tags["id"] != `ns=3;s="Exchange"."Temp_Zone_1"` {
		t.Fatalf("escaped tag unescape mismatch: got %q", pk.Tags["id"])
	}
	if pk.ValueType != ValueTypeFloat {
		t.Fatalf("unexpected value_type %q", pk.ValueType)
	}
}
