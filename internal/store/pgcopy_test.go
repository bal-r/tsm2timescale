package store

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func TestBinaryCopyWriterWireFormat(t *testing.T) {
	var buf bytes.Buffer
	w := NewBinaryCopyWriter(&buf)
	ts := time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)

	w.BeginRow(7)
	w.WriteTimestamptz(ts)
	w.WriteInt16(123)
	w.WriteInt32(42)
	w.WriteInt64(1974493)
	w.WriteFloat32(26.6)
	w.WriteBool(true)
	w.WriteNull()
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	raw := buf.Bytes()
	if !bytes.Equal(raw[:19], pgCopyHeader[:]) {
		t.Fatalf("invalid PGCOPY header")
	}
	if !bytes.Equal(raw[len(raw)-2:], pgCopyTrailer[:]) {
		t.Fatalf("invalid PGCOPY trailer")
	}
	if got := int16(binary.BigEndian.Uint16(raw[19:21])); got != 7 {
		t.Fatalf("want 7 cols, got %d", got)
	}
	if gotLen := int32(binary.BigEndian.Uint32(raw[21:25])); gotLen != 8 {
		t.Fatalf("want ts len 8, got %d", gotLen)
	}
	wantPgUs := ts.UnixMicro() - pgEpochUnixMicro
	if gotUs := int64(binary.BigEndian.Uint64(raw[25:33])); gotUs != wantPgUs {
		t.Fatalf("want pg us %d, got %d", wantPgUs, gotUs)
	}
	_ = math.Float32bits(26.6)
}

func TestBinaryCopyWriterTextStripsNul(t *testing.T) {
	var buf bytes.Buffer
	w := NewBinaryCopyWriter(&buf)
	w.BeginRow(1)
	w.WriteText("abc\x00def")
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	raw := buf.Bytes()
	if bytes.Contains(raw[21:len(raw)-2], []byte{0}) {
		// Field length is 4 bytes (0,0,0,6) followed by "abcdef".
		payload := raw[25 : len(raw)-2]
		if string(payload) != "abcdef" {
			t.Fatalf("expected NUL-stripped payload 'abcdef', got %q", string(payload))
		}
	}
}
