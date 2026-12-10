package store

import (
	"encoding/binary"
	"io"
	"math"
	"strings"
	"time"
)

const (
	pgEpochUnixMicro int64 = 946684800_000_000 // 2000-01-01T00:00:00Z in Unix microseconds
	pgCopyBufSize          = 4 * 1024 * 1024   // 4 MiB direct staging buffer
	pgCopyFlushThresh      = pgCopyBufSize - 64*1024
)

var pgCopyHeader = [19]byte{
	'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xff, '\r', '\n', 0x00,
	0, 0, 0, 0, // flags
	0, 0, 0, 0, // header extension length
}

var pgCopyTrailer = [2]byte{0xff, 0xff}

// BinaryCopyWriter writes PostgreSQL FORMAT binary COPY streams directly into a 4 MiB byte slice
// with zero bufio.Writer calls per field, zero heap allocations, and zero interface{} boxing.
type BinaryCopyWriter struct {
	w   io.Writer
	buf []byte
	pos int
	err error
}

// NewBinaryCopyWriter allocates a 4 MiB direct staging buffer and writes the 19-byte PGCOPY header.
func NewBinaryCopyWriter(w io.Writer) *BinaryCopyWriter {
	buf := make([]byte, pgCopyBufSize)
	copy(buf, pgCopyHeader[:])
	return &BinaryCopyWriter{
		w:   w,
		buf: buf,
		pos: len(pgCopyHeader),
	}
}

func (b *BinaryCopyWriter) flush() {
	if b.err != nil || b.pos == 0 {
		return
	}
	_, b.err = b.w.Write(b.buf[:b.pos])
	b.pos = 0
}

func (b *BinaryCopyWriter) ensureSpace(n int) bool {
	if b.err != nil {
		return false
	}
	if b.pos+n > len(b.buf) {
		b.flush()
		if b.err != nil {
			return false
		}
	}
	return true
}

// Err returns the first sticky write error encountered.
func (b *BinaryCopyWriter) Err() error {
	return b.err
}

// BeginRow writes the 2-byte big-endian column count for a new tuple and flushes if near capacity.
func (b *BinaryCopyWriter) BeginRow(numCols int16) {
	if b.err != nil {
		return
	}
	if b.pos >= pgCopyFlushThresh {
		b.flush()
		if b.err != nil {
			return
		}
	}
	binary.BigEndian.PutUint16(b.buf[b.pos:], uint16(numCols))
	b.pos += 2
}

// WriteNull writes a 4-byte NULL field marker (-1).
func (b *BinaryCopyWriter) WriteNull() {
	if !b.ensureSpace(4) {
		return
	}
	b.buf[b.pos] = 0xff
	b.buf[b.pos+1] = 0xff
	b.buf[b.pos+2] = 0xff
	b.buf[b.pos+3] = 0xff
	b.pos += 4
}

// WriteTimestamptz writes a TIMESTAMPTZ (8-byte int64 microseconds since 2000-01-01 UTC).
func (b *BinaryCopyWriter) WriteTimestamptz(t time.Time) {
	if !b.ensureSpace(12) {
		return
	}
	pgMicro := t.UTC().UnixMicro() - pgEpochUnixMicro
	binary.BigEndian.PutUint32(b.buf[b.pos:], 8)
	binary.BigEndian.PutUint64(b.buf[b.pos+4:], uint64(pgMicro))
	b.pos += 12
}

// WriteTimestamptzMicro writes a TIMESTAMPTZ directly from Unix microseconds.
func (b *BinaryCopyWriter) WriteTimestamptzMicro(unixMicro int64) {
	if !b.ensureSpace(12) {
		return
	}
	pgMicro := unixMicro - pgEpochUnixMicro
	binary.BigEndian.PutUint32(b.buf[b.pos:], 8)
	binary.BigEndian.PutUint64(b.buf[b.pos+4:], uint64(pgMicro))
	b.pos += 12
}

// WriteInt16 writes a SMALLINT (2-byte big-endian int16).
func (b *BinaryCopyWriter) WriteInt16(v int16) {
	if !b.ensureSpace(6) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 2)
	binary.BigEndian.PutUint16(b.buf[b.pos+4:], uint16(v))
	b.pos += 6
}

// WriteInt32 writes an INTEGER (4-byte big-endian int32).
func (b *BinaryCopyWriter) WriteInt32(v int32) {
	if !b.ensureSpace(8) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 4)
	binary.BigEndian.PutUint32(b.buf[b.pos+4:], uint32(v))
	b.pos += 8
}

// WriteInt64 writes a BIGINT (8-byte big-endian int64).
func (b *BinaryCopyWriter) WriteInt64(v int64) {
	if !b.ensureSpace(12) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 8)
	binary.BigEndian.PutUint64(b.buf[b.pos+4:], uint64(v))
	b.pos += 12
}

// WriteFloat32 writes a REAL (4-byte IEEE-754 big-endian float32).
func (b *BinaryCopyWriter) WriteFloat32(v float32) {
	if !b.ensureSpace(8) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 4)
	binary.BigEndian.PutUint32(b.buf[b.pos+4:], math.Float32bits(v))
	b.pos += 8
}

// WriteFloat64 writes a DOUBLE PRECISION (8-byte IEEE-754 big-endian float64).
func (b *BinaryCopyWriter) WriteFloat64(v float64) {
	if !b.ensureSpace(12) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 8)
	binary.BigEndian.PutUint64(b.buf[b.pos+4:], math.Float64bits(v))
	b.pos += 12
}

// WriteBool writes a BOOLEAN (1-byte 0/1).
func (b *BinaryCopyWriter) WriteBool(v bool) {
	if !b.ensureSpace(5) {
		return
	}
	binary.BigEndian.PutUint32(b.buf[b.pos:], 1)
	if v {
		b.buf[b.pos+4] = 1
	} else {
		b.buf[b.pos+4] = 0
	}
	b.pos += 5
}

// WriteText writes a UTF-8 TEXT column value, stripping any forbidden NUL bytes.
func (b *BinaryCopyWriter) WriteText(s string) {
	if b.err != nil {
		return
	}
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	need := 4 + len(s)
	if need <= len(b.buf) {
		if !b.ensureSpace(need) {
			return
		}
		binary.BigEndian.PutUint32(b.buf[b.pos:], uint32(len(s)))
		b.pos += 4
		copy(b.buf[b.pos:], s)
		b.pos += len(s)
		return
	}
	b.flush()
	if b.err != nil {
		return
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(s)))
	if _, err := b.w.Write(hdr[:]); err != nil {
		b.err = err
		return
	}
	_, b.err = io.WriteString(b.w, s)
}

// Finish writes the 2-byte PGCOPY trailer and flushes the buffer.
func (b *BinaryCopyWriter) Finish() error {
	if b.err != nil {
		return b.err
	}
	if !b.ensureSpace(2) {
		return b.err
	}
	b.buf[b.pos] = 0xff
	b.buf[b.pos+1] = 0xff
	b.pos += 2
	b.flush()
	return b.err
}
