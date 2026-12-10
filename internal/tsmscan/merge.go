package tsmscan

import (
	"bytes"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/influxdata/influxdb/v2/tsdb"
	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

// MergeMode controls whether blocks are scan-counted or fully streamed into sample callbacks.
type MergeMode int

const (
	ModeScan MergeMode = iota
	ModeStream
)

// SamplePoint represents a single typed time-series sample at exact nanosecond resolution.
type SamplePoint struct {
	TsNs  int64
	Type  string // 'f64' | 'i64' | 'bool' | 'text'
	F64   float64
	I64   int64
	Bool  bool
	Text  string
	Valid bool
}

// FormatValueText formats a SamplePoint's value as human-readable text (used for quarantine records).
func (p SamplePoint) FormatValueText() string {
	switch p.Type {
	case ValueTypeFloat:
		return fmt.Sprintf("%.17g", p.F64)
	case ValueTypeInt:
		return fmt.Sprintf("%d", p.I64)
	case ValueTypeBool:
		if p.Bool {
			return "true"
		}
		return "false"
	case ValueTypeText:
		return p.Text
	default:
		return ""
	}
}

// ValuesEqual reports whether two SamplePoints of the same type carry identical values.
func ValuesEqual(a, b SamplePoint) bool {
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case ValueTypeFloat:
		if math.IsNaN(a.F64) && math.IsNaN(b.F64) {
			return true
		}
		return a.F64 == b.F64
	case ValueTypeInt:
		return a.I64 == b.I64
	case ValueTypeBool:
		return a.Bool == b.Bool
	case ValueTypeText:
		return a.Text == b.Text
	default:
		return false
	}
}

// DigestAccumulator computes the canonical SHA-256 digest of a sorted (ts_ns, value) stream
// using an inline 4 KiB staging buffer so hash.Hash.Write is invoked ~240x fewer times.
type DigestAccumulator struct {
	h   hash.Hash
	buf [4096]byte
	pos int
}

// NewDigestAccumulator creates a canonical SHA-256 stream digest calculator.
func NewDigestAccumulator() *DigestAccumulator {
	return &DigestAccumulator{h: sha256.New()}
}

func (d *DigestAccumulator) flush() {
	if d.pos > 0 {
		_, _ = d.h.Write(d.buf[:d.pos])
		d.pos = 0
	}
}

// Add folds a single sorted SamplePoint into the running SHA-256 digest.
func (d *DigestAccumulator) Add(p SamplePoint) {
	if d.pos+24 > len(d.buf) {
		d.flush()
	}
	b := d.buf[d.pos:]
	binary.BigEndian.PutUint64(b[0:8], uint64(p.TsNs))
	switch p.Type {
	case ValueTypeFloat:
		b[8] = 0
		var bits uint64
		if math.IsNaN(p.F64) {
			bits = 0x7ff8000000000001
		} else if p.F64 == 0 {
			bits = 0 // Normalize -0.0 and +0.0 across binary COPY & SQL round-trips
		} else {
			bits = math.Float64bits(p.F64)
		}
		binary.BigEndian.PutUint64(b[9:17], bits)
		d.pos += 17
	case ValueTypeInt:
		b[8] = 1
		binary.BigEndian.PutUint64(b[9:17], uint64(p.I64))
		d.pos += 17
	case ValueTypeBool:
		b[8] = 2
		if p.Bool {
			b[9] = 1
		} else {
			b[9] = 0
		}
		d.pos += 10
	case ValueTypeText:
		b[8] = 3
		binary.BigEndian.PutUint32(b[9:13], uint32(len(p.Text)))
		d.pos += 13
		if len(p.Text) > 0 {
			if d.pos+len(p.Text) <= len(d.buf) {
				copy(d.buf[d.pos:], p.Text)
				d.pos += len(p.Text)
			} else {
				d.flush()
				_, _ = d.h.Write([]byte(p.Text))
			}
		}
	}
}

// AddFloat folds a single sorted float64 sample without pointer-bearing struct copies.
func (d *DigestAccumulator) AddFloat(tsNs int64, fv float64) {
	if d.pos+17 > len(d.buf) {
		d.flush()
	}
	b := d.buf[d.pos:]
	binary.BigEndian.PutUint64(b[0:8], uint64(tsNs))
	b[8] = 0
	var bits uint64
	if math.IsNaN(fv) {
		bits = 0x7ff8000000000001
	} else if fv == 0 {
		bits = 0
	} else {
		bits = math.Float64bits(fv)
	}
	binary.BigEndian.PutUint64(b[9:17], bits)
	d.pos += 17
}

// AddInt folds a single sorted int64 sample without pointer-bearing struct copies.
func (d *DigestAccumulator) AddInt(tsNs int64, iv int64) {
	if d.pos+17 > len(d.buf) {
		d.flush()
	}
	b := d.buf[d.pos:]
	binary.BigEndian.PutUint64(b[0:8], uint64(tsNs))
	b[8] = 1
	binary.BigEndian.PutUint64(b[9:17], uint64(iv))
	d.pos += 17
}

// SumHex returns the lowercase hex-encoded SHA-256 digest.
func (d *DigestAccumulator) SumHex() string {
	d.flush()
	return hex.EncodeToString(d.h.Sum(nil))
}

// WindowStats summarizes the exact counts, bounds, LWW conflicts, and digest for a merged window.
type WindowStats struct {
	RawCount         int64
	DedupCount       int64
	LWWConflicts     int64 // Timestamps where >=2 files had differing values (resolved by highest filename)
	DuplicateDropped int64 // Total duplicate points collapsed (RawCount - DedupCount)
	BlocksVerified   int64 // Total TSM blocks whose IEEE CRC32 checksum was verified
	BlocksDeduped    int64 // Byte-identical lower-priority TSM blocks skipped after CRC32 check
	LogicalTSMBytes  int64 // Sum of compressed TSM block bytes excluding byte-identical duplicates
	MinNs            int64
	MaxNs            int64
	SHA256           string
	FirstPoint       SamplePoint
	LastPoint        SamplePoint
}

func (s *WindowStats) observePoint(p SamplePoint) {
	if s.DedupCount == 0 {
		s.MinNs = p.TsNs
		s.MaxNs = p.TsNs
		s.FirstPoint = p
	} else {
		if p.TsNs < s.MinNs {
			s.MinNs = p.TsNs
		}
		if p.TsNs > s.MaxNs {
			s.MaxNs = p.TsNs
		}
	}
	s.LastPoint = p
	s.DedupCount++
}

const cursorReadAheadBytes = 16 * 1024 // 16 KiB sequential read-ahead buffer (keeps live Go heap ~1.5 GiB across 6 workers on 807-file shards, preventing GC thrashing)

type fileBlockCursor struct {
	file       *FileMeta
	osFile     *os.File
	buf        []byte
	bufOffset  int64
	bufValid   int
	entries    []tsm1.IndexEntry
	tombstones []tsm1.TimeRange
	idx        int
}

func (c *fileBlockCursor) cur() *tsm1.IndexEntry {
	return &c.entries[c.idx]
}

func (c *fileBlockCursor) closeFile() {
	if c.osFile != nil {
		_ = c.osFile.Close()
		c.osFile = nil
	}
	c.buf = nil
}

func (c *fileBlockCursor) readAndVerifyCRC(key []byte, entry *tsm1.IndexEntry) (uint32, []byte, error) {
	if entry.Size < 5 {
		return 0, nil, fmt.Errorf("corrupt TSM IndexEntry size=%d in %s offset=%d", entry.Size, c.file.Path, entry.Offset)
	}
	if c.osFile == nil {
		f, err := os.Open(c.file.Path) // Strictly O_RDONLY
		if err != nil {
			return 0, nil, fmt.Errorf("open TSM read-only %q: %w", c.file.Path, err)
		}
		c.osFile = f
	}

	need := int(entry.Size)
	relStart := entry.Offset - c.bufOffset
	if c.buf == nil || relStart < 0 || relStart+int64(need) > int64(c.bufValid) {
		allocSize := cursorReadAheadBytes
		if need > allocSize {
			allocSize = need
		}
		if cap(c.buf) < allocSize {
			c.buf = make([]byte, allocSize)
		} else {
			c.buf = c.buf[:allocSize]
		}
		n, err := c.osFile.ReadAt(c.buf, entry.Offset)
		if err != nil && err != io.EOF {
			return 0, nil, fmt.Errorf("ReadAt %s offset=%d size=%d: %w", c.file.Path, entry.Offset, need, err)
		}
		if n < need {
			return 0, nil, fmt.Errorf("short ReadAt %s offset=%d: got %d, want %d", c.file.Path, entry.Offset, n, need)
		}
		c.bufOffset = entry.Offset
		c.bufValid = n
		relStart = 0
	}

	chunk := c.buf[relStart : relStart+int64(need)]
	expectedCRC := binary.BigEndian.Uint32(chunk[0:4])
	rawBlock := chunk[4:]
	actualCRC := crc32.ChecksumIEEE(rawBlock)
	if actualCRC != expectedCRC {
		return 0, nil, fmt.Errorf(
			"CRC32 checksum mismatch in %s key=%q offset=%d: expected 0x%08x, got 0x%08x",
			c.file.Path, string(key), entry.Offset, expectedCRC, actualCRC,
		)
	}
	return expectedCRC, rawBlock, nil
}

type blockCursorHeap []*fileBlockCursor

func (h blockCursorHeap) Len() int { return len(h) }
func (h blockCursorHeap) Less(i, j int) bool {
	ei, ej := h[i].cur(), h[j].cur()
	if ei.MinTime != ej.MinTime {
		return ei.MinTime < ej.MinTime
	}
	if ei.MaxTime != ej.MaxTime {
		return ei.MaxTime < ej.MaxTime
	}
	// Higher priority file comes FIRST so byte-identical lower-priority duplicates are popped right after!
	return h[i].file.Priority > h[j].file.Priority
}
func (h blockCursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *blockCursorHeap) Push(x any)   { *h = append(*h, x.(*fileBlockCursor)) }
func (h *blockCursorHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

type decodedStream struct {
	priority int
	points   []SamplePoint
	pos      int
}

func pStreamLess(a, b *decodedStream) bool {
	ta := a.points[a.pos].TsNs
	tb := b.points[b.pos].TsNs
	if ta != tb {
		return ta < tb
	}
	// Lexicographically greatest %09d-%09d.tsm filename (highest Priority) wins!
	return a.priority > b.priority
}

type pointStreamHeap []*decodedStream

func (h *pointStreamHeap) pushTyped(s *decodedStream) {
	*h = append(*h, s)
	sarr := *h
	i := len(sarr) - 1
	for i > 0 {
		parent := (i - 1) >> 1
		if !pStreamLess(sarr[i], sarr[parent]) {
			break
		}
		sarr[i], sarr[parent] = sarr[parent], sarr[i]
		i = parent
	}
}

func (h *pointStreamHeap) popTyped() *decodedStream {
	sarr := *h
	n := len(sarr) - 1
	top := sarr[0]
	sarr[0] = sarr[n]
	sarr[n] = nil
	sarr = sarr[:n]
	*h = sarr
	if n > 1 {
		h.siftDown0()
	}
	return top
}

func (h *pointStreamHeap) siftDown0() {
	sarr := *h
	n := len(sarr)
	i := 0
	for {
		left := (i << 1) + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && pStreamLess(sarr[right], sarr[left]) {
			smallest = right
		}
		if !pStreamLess(sarr[smallest], sarr[i]) {
			break
		}
		sarr[i], sarr[smallest] = sarr[smallest], sarr[i]
		i = smallest
	}
}

type decodeScratch struct {
	floats   tsdb.FloatArray
	ints     tsdb.IntegerArray
	uints    tsdb.UnsignedArray
	bools    tsdb.BooleanArray
	strs     tsdb.StringArray
	freeBufs [][]SamplePoint
}

func (sc *decodeScratch) getPointBuf(capHint int) []SamplePoint {
	if n := len(sc.freeBufs); n > 0 {
		b := sc.freeBufs[n-1]
		sc.freeBufs[n-1] = nil
		sc.freeBufs = sc.freeBufs[:n-1]
		if cap(b) >= capHint {
			return b[:0]
		}
	}
	if capHint < 1024 {
		capHint = 1024
	}
	return make([]SamplePoint, 0, capHint)
}

func (sc *decodeScratch) putPointBuf(b []SamplePoint) {
	if cap(b) >= 64 {
		sc.freeBufs = append(sc.freeBufs, b[:0])
	}
}

func isTombstoned(ts int64, ranges []tsm1.TimeRange) bool {
	for _, r := range ranges {
		if ts >= r.Min && ts <= r.Max {
			return true
		}
	}
	return false
}

func overlapsTombstones(minT, maxT int64, ranges []tsm1.TimeRange) bool {
	for _, r := range ranges {
		if r.Max >= minT && r.Min <= maxT {
			return true
		}
	}
	return false
}

func decodeBlockFiltered(
	rawBlock []byte,
	valType string,
	winMinInc int64,
	winMaxInc int64,
	tombstones []tsm1.TimeRange,
	sc *decodeScratch,
) ([]SamplePoint, bool, error) {
	if len(rawBlock) == 0 {
		return nil, true, nil
	}
	blockType := rawBlock[0]
	hasTomb := len(tombstones) > 0
	var out []SamplePoint
	strictlyAsc := true

	switch blockType {
	case tsm1.BlockFloat64:
		if err := tsm1.DecodeFloatArrayBlock(rawBlock, &sc.floats); err != nil {
			return nil, false, err
		}
		ts := sc.floats.Timestamps
		vs := sc.floats.Values
		out = sc.getPointBuf(len(ts))
		for i := range ts {
			t := ts[i]
			if t < winMinInc || t > winMaxInc {
				continue
			}
			if hasTomb && isTombstoned(t, tombstones) {
				continue
			}
			if len(out) > 0 && t <= out[len(out)-1].TsNs {
				strictlyAsc = false
			}
			out = append(out, SamplePoint{TsNs: t, Type: valType, F64: vs[i], Valid: true})
		}
	case tsm1.BlockInteger:
		if err := tsm1.DecodeIntegerArrayBlock(rawBlock, &sc.ints); err != nil {
			return nil, false, err
		}
		ts := sc.ints.Timestamps
		vs := sc.ints.Values
		out = sc.getPointBuf(len(ts))
		for i := range ts {
			t := ts[i]
			if t < winMinInc || t > winMaxInc {
				continue
			}
			if hasTomb && isTombstoned(t, tombstones) {
				continue
			}
			if len(out) > 0 && t <= out[len(out)-1].TsNs {
				strictlyAsc = false
			}
			out = append(out, SamplePoint{TsNs: t, Type: valType, I64: vs[i], Valid: true})
		}
	case tsm1.BlockUnsigned:
		if err := tsm1.DecodeUnsignedArrayBlock(rawBlock, &sc.uints); err != nil {
			return nil, false, err
		}
		ts := sc.uints.Timestamps
		vs := sc.uints.Values
		out = sc.getPointBuf(len(ts))
		for i := range ts {
			t := ts[i]
			if t < winMinInc || t > winMaxInc {
				continue
			}
			if hasTomb && isTombstoned(t, tombstones) {
				continue
			}
			if len(out) > 0 && t <= out[len(out)-1].TsNs {
				strictlyAsc = false
			}
			iv := int64(vs[i])
			if vs[i] > math.MaxInt64 {
				iv = math.MaxInt64
			}
			out = append(out, SamplePoint{TsNs: t, Type: valType, I64: iv, Valid: true})
		}
	case tsm1.BlockBoolean:
		if err := tsm1.DecodeBooleanArrayBlock(rawBlock, &sc.bools); err != nil {
			return nil, false, err
		}
		ts := sc.bools.Timestamps
		vs := sc.bools.Values
		out = sc.getPointBuf(len(ts))
		for i := range ts {
			t := ts[i]
			if t < winMinInc || t > winMaxInc {
				continue
			}
			if hasTomb && isTombstoned(t, tombstones) {
				continue
			}
			if len(out) > 0 && t <= out[len(out)-1].TsNs {
				strictlyAsc = false
			}
			out = append(out, SamplePoint{TsNs: t, Type: valType, Bool: vs[i], Valid: true})
		}
	case tsm1.BlockString:
		if err := tsm1.DecodeStringArrayBlock(rawBlock, &sc.strs); err != nil {
			return nil, false, err
		}
		ts := sc.strs.Timestamps
		vs := sc.strs.Values
		out = sc.getPointBuf(len(ts))
		for i := range ts {
			t := ts[i]
			if t < winMinInc || t > winMaxInc {
				continue
			}
			if hasTomb && isTombstoned(t, tombstones) {
				continue
			}
			if len(out) > 0 && t <= out[len(out)-1].TsNs {
				strictlyAsc = false
			}
			// Copy string defensively in case underlying mmap buffer is later unmapped.
			sCopy := strings.Clone(vs[i])
			out = append(out, SamplePoint{TsNs: t, Type: valType, Text: sCopy, Valid: true})
		}
	default:
		return nil, false, fmt.Errorf("unsupported block type %d", blockType)
	}

	return out, strictlyAsc, nil
}

// MergeSignalWindow merges all TSM files of sig overlapping inclusive [winMinInc, winMaxInc]:
//   - Opens each TSM file strictly read-only via ReaderPool (tsm1.NewTSMReader).
//   - Verifies IEEE CRC32 checksums on 100% of overlapping TSM blocks.
//   - Applies .tombstone deletions per file.
//   - Collapses byte-identical lower-priority TSM blocks in O(1) after CRC32 + bytes.Equal check.
//   - Performs exact nanosecond k-way LWW merge (lexicographically greatest %09d-%09d.tsm wins).
func MergeSignalWindow(
	pool *ReaderPool,
	sig *SignalEntry,
	winMinInc int64,
	winMaxInc int64,
	mode MergeMode,
	computeDigest bool,
	emit func(SamplePoint) error,
) (WindowStats, error) {
	var stats WindowStats
	if winMinInc > winMaxInc {
		return stats, nil
	}

	var allCursors []*fileBlockCursor
	defer func() {
		for _, c := range allCursors {
			c.closeFile()
		}
	}()

	var bHeap blockCursorHeap
	for _, ref := range sig.Files {
		if ref.MaxTime < winMinInc || ref.MinTime > winMaxInc {
			continue
		}
		allEntries, tombs, err := pool.LookupEntriesAndTombstones(ref.File, sig.Parsed.CompositeKey)
		if err != nil {
			return stats, err
		}
		if len(allEntries) == 0 {
			continue
		}
		// Binary search first block with MaxTime >= winMinInc.
		startIdx := sort.Search(len(allEntries), func(i int) bool {
			return allEntries[i].MaxTime >= winMinInc
		})
		if startIdx >= len(allEntries) || allEntries[startIdx].MinTime > winMaxInc {
			continue
		}
		endIdx := startIdx
		for endIdx < len(allEntries) && allEntries[endIdx].MinTime <= winMaxInc {
			endIdx++
		}
		cur := &fileBlockCursor{
			file:       ref.File,
			entries:    allEntries[startIdx:endIdx],
			tombstones: tombs,
			idx:        0,
		}
		allCursors = append(allCursors, cur)
		bHeap = append(bHeap, cur)
	}

	if len(bHeap) == 0 {
		return stats, nil
	}
	heap.Init(&bHeap)

	var pHeap pointStreamHeap
	var scratch decodeScratch
	var digest *DigestAccumulator
	if computeDigest {
		digest = NewDigestAccumulator()
	}

	drainPointHeap := func(limitExclusive int64, drainAll bool) error {
		// Ultra-fast 2-stream merge path (zero heap sift / zero allocations on overlapping compaction pairs!)
		for len(pHeap) == 2 {
			s0, s1 := pHeap[0], pHeap[1]
			p0 := s0.points[s0.pos]
			p1 := s1.points[s1.pos]
			minT := p0.TsNs
			if p1.TsNs < minT {
				minT = p1.TsNs
			}
			if !drainAll && minT >= limitExclusive {
				break
			}
			var winner SamplePoint
			if p0.TsNs < p1.TsNs {
				winner = p0
				stats.RawCount++
				s0.pos++
			} else if p1.TsNs < p0.TsNs {
				winner = p1
				stats.RawCount++
				s1.pos++
			} else {
				var dup SamplePoint
				if s0.priority >= s1.priority {
					winner, dup = p0, p1
				} else {
					winner, dup = p1, p0
				}
				stats.RawCount += 2
				if !ValuesEqual(winner, dup) {
					stats.LWWConflicts++
				}
				s0.pos++
				s1.pos++
			}
			stats.observePoint(winner)
			if digest != nil {
				digest.Add(winner)
			}
			if emit != nil {
				if err := emit(winner); err != nil {
					return err
				}
			}
			done0 := s0.pos >= len(s0.points)
			done1 := s1.pos >= len(s1.points)
			if done0 && done1 {
				scratch.putPointBuf(s0.points)
				scratch.putPointBuf(s1.points)
				pHeap[0], pHeap[1] = nil, nil
				pHeap = pHeap[:0]
				break
			} else if done0 {
				scratch.putPointBuf(s0.points)
				pHeap[0] = s1
				pHeap[1] = nil
				pHeap = pHeap[:1]
				break
			} else if done1 {
				scratch.putPointBuf(s1.points)
				pHeap[1] = nil
				pHeap = pHeap[:1]
				break
			}
		}
		if len(pHeap) == 2 && pStreamLess(pHeap[1], pHeap[0]) {
			pHeap[0], pHeap[1] = pHeap[1], pHeap[0]
		}

		for len(pHeap) > 0 {
			headTs := pHeap[0].points[pHeap[0].pos].TsNs
			if !drainAll && headTs >= limitExclusive {
				break
			}
			top := pHeap[0]
			winner := top.points[top.pos]
			stats.RawCount++
			top.pos++
			if top.pos < len(top.points) {
				pHeap.siftDown0()
			} else {
				_ = pHeap.popTyped()
				scratch.putPointBuf(top.points)
			}

			hadValueConflict := false
			for len(pHeap) > 0 && pHeap[0].points[pHeap[0].pos].TsNs == winner.TsNs {
				dupStream := pHeap[0]
				dupPt := dupStream.points[dupStream.pos]
				stats.RawCount++
				if !ValuesEqual(winner, dupPt) {
					hadValueConflict = true
				}
				dupStream.pos++
				if dupStream.pos < len(dupStream.points) {
					pHeap.siftDown0()
				} else {
					_ = pHeap.popTyped()
					scratch.putPointBuf(dupStream.points)
				}
			}
			if hadValueConflict {
				stats.LWWConflicts++
			}
			stats.observePoint(winner)
			if digest != nil {
				digest.Add(winner)
			}
			if emit != nil {
				if err := emit(winner); err != nil {
					return err
				}
			}
		}
		return nil
	}

	advanceCursor := func(cur *fileBlockCursor) {
		cur.idx++
		if cur.idx < len(cur.entries) {
			heap.Push(&bHeap, cur)
		} else {
			cur.closeFile()
		}
	}

	var highCopy []byte

	for len(bHeap) > 0 {
		nextBlockMin := bHeap[0].cur().MinTime
		if len(pHeap) > 0 && pHeap[0].points[pHeap[0].pos].TsNs < nextBlockMin {
			if err := drainPointHeap(nextBlockMin, false); err != nil {
				return stats, err
			}
		}

		cur := heap.Pop(&bHeap).(*fileBlockCursor)
		entry := *cur.cur()
		crcHigh, rawHighView, err := cur.readAndVerifyCRC(sig.Parsed.CompositeKey, &entry)
		if err != nil {
			return stats, err
		}
		// Copy rawHighView into reusable highCopy before advanceCursor (which closes cur if at last block).
		if cap(highCopy) < len(rawHighView) {
			highCopy = make([]byte, len(rawHighView))
		} else {
			highCopy = highCopy[:len(rawHighView)]
		}
		copy(highCopy, rawHighView)
		rawHigh := highCopy

		stats.BlocksVerified++
		stats.LogicalTSMBytes += int64(entry.Size)

		fullInWindow := entry.MinTime >= winMinInc && entry.MaxTime <= winMaxInc
		highHasTomb := overlapsTombstones(entry.MinTime, entry.MaxTime, cur.tombstones)

		// Advance cur before inspecting duplicate lower-priority blocks on bHeap.
		advanceCursor(cur)

		// Check if immediately following blocks in bHeap (lower-priority files) are byte-identical!
		var cachedBlockCount int = -1
		if fullInWindow && !highHasTomb {
			var deferred []*fileBlockCursor
			for len(bHeap) > 0 {
				cand := bHeap[0]
				ce := cand.cur()
				if ce.MinTime != entry.MinTime || ce.MaxTime != entry.MaxTime || ce.Size != entry.Size {
					break
				}
				cand = heap.Pop(&bHeap).(*fileBlockCursor)
				if overlapsTombstones(ce.MinTime, ce.MaxTime, cand.tombstones) {
					deferred = append(deferred, cand)
					continue
				}
				crcLow, rawLow, err := cand.readAndVerifyCRC(sig.Parsed.CompositeKey, ce)
				if err != nil {
					return stats, err
				}
				stats.BlocksVerified++
				if crcLow == crcHigh && bytes.Equal(rawLow, rawHigh) {
					if cachedBlockCount < 0 {
						n, err := tsm1.BlockCount(rawHigh)
						if err != nil {
							return stats, fmt.Errorf("BlockCount %s: %w", cur.file.Path, err)
						}
						cachedBlockCount = n
					}
					stats.RawCount += int64(cachedBlockCount)
					stats.BlocksDeduped++
					advanceCursor(cand)
				} else {
					// Same (MinTime, MaxTime, Size) but different bytes! Put back to decode via pointHeap.
					deferred = append(deferred, cand)
				}
			}
			for _, d := range deferred {
				de := *d.cur()
				_, rawD, err := d.readAndVerifyCRC(sig.Parsed.CompositeKey, &de)
				if err != nil {
					return stats, err
				}
				if overlapsTombstones(de.MinTime, de.MaxTime, d.tombstones) {
					stats.BlocksVerified++
				}
				stats.LogicalTSMBytes += int64(de.Size)
				pts, asc, err := decodeBlockFiltered(rawD, sig.Parsed.ValueType, winMinInc, winMaxInc, d.tombstones, &scratch)
				if err != nil {
					return stats, fmt.Errorf("decode %s: %w", d.file.Path, err)
				}
				if !asc {
					sort.SliceStable(pts, func(i, j int) bool { return pts[i].TsNs < pts[j].TsNs })
				}
				if len(pts) > 0 {
					pHeap.pushTyped(&decodedStream{priority: d.file.Priority, points: pts})
				} else {
					scratch.putPointBuf(pts)
				}
				advanceCursor(d)
			}
		}

		// Fast path: if pHeap is completely empty AND this block is strictly isolated before any remaining block in bHeap!
		isolated := len(pHeap) == 0 && fullInWindow && !highHasTomb &&
			(len(bHeap) == 0 || entry.MaxTime < bHeap[0].cur().MinTime)

		if isolated && mode == ModeScan && digest == nil && emit == nil {
			n := cachedBlockCount
			if n < 0 {
				var err error
				n, err = tsm1.BlockCount(rawHigh)
				if err != nil {
					return stats, fmt.Errorf("BlockCount %s: %w", cur.file.Path, err)
				}
			}
			if n > 0 {
				if stats.DedupCount == 0 {
					stats.MinNs = entry.MinTime
					stats.MaxNs = entry.MaxTime
				} else {
					if entry.MinTime < stats.MinNs {
						stats.MinNs = entry.MinTime
					}
					if entry.MaxTime > stats.MaxNs {
						stats.MaxNs = entry.MaxTime
					}
				}
				stats.RawCount += int64(n)
				stats.DedupCount += int64(n)
			}
			continue
		}

		pts, asc, err := decodeBlockFiltered(rawHigh, sig.Parsed.ValueType, winMinInc, winMaxInc, cur.tombstones, &scratch)
		if err != nil {
			return stats, fmt.Errorf("decode %s: %w", cur.file.Path, err)
		}
		if isolated && asc {
			stats.RawCount += int64(len(pts))
			for _, pt := range pts {
				stats.observePoint(pt)
				if digest != nil {
					digest.Add(pt)
				}
				if emit != nil {
					if err := emit(pt); err != nil {
						return stats, err
					}
				}
			}
			scratch.putPointBuf(pts)
			continue
		}

		if !asc {
			sort.SliceStable(pts, func(i, j int) bool { return pts[i].TsNs < pts[j].TsNs })
		}
		if len(pts) > 0 {
			pHeap.pushTyped(&decodedStream{priority: cur.file.Priority, points: pts})
		} else {
			scratch.putPointBuf(pts)
		}
	}

	if err := drainPointHeap(0, true); err != nil {
		return stats, err
	}

	stats.DuplicateDropped = stats.RawCount - stats.DedupCount
	if digest != nil && stats.DedupCount > 0 {
		stats.SHA256 = digest.SumHex()
	}
	return stats, nil
}
