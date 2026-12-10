package tsmscan

import (
	"bytes"
	"container/heap"
	"fmt"
	"sort"

	"github.com/influxdata/influxdb/v2/tsdb"
	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

// SignalCursor is a pull-based streaming iterator over the exact LWW-merged, CRC32-verified,
// deduplicated samples of one SignalEntry within [winMinInc, winMaxInc].
//
// It shares the exact merge semantics of MergeSignalWindow without spawning goroutines or
// channels per signal, keeping RAM bounded to ~64 KiB per active signal even for 10B-point days.
type SignalCursor struct {
	sig        *SignalEntry
	winMinInc  int64
	winMaxInc  int64
	allCursors []*fileBlockCursor
	bHeap      blockCursorHeap
	pHeap      pointStreamHeap
	scratch    decodeScratch
	digest     *DigestAccumulator
	stats      WindowStats
	highCopy   []byte

	// Fast-path buffers for isolated single-block drains without touching pHeap or allocating SamplePoint slices.
	isoMode   uint8 // 0=none, 1=floats, 2=ints, 3=generic SamplePoint
	isoFloats tsdb.FloatArray
	isoInts   tsdb.IntegerArray
	isoBuf    []SamplePoint
	isoPos    int
	isoLen    int

	// Current decoded sample stored directly on the cursor (zero 64-byte SamplePoint struct copying in Advance!).
	CurTs   int64
	CurF64  float64
	CurI64  int64
	CurBool bool
	CurText string
	CurType string

	// Track last observed scalar for Stats() without pointer-bearing struct writes per point.
	hasLastFast bool
	lastFastTs  int64
	lastFastF64 float64
	lastFastI64 int64
	lastFastTyp string

	closed bool
}

// NewSignalCursor opens a pull-based streaming cursor for sig over [winMinInc, winMaxInc].
// Call Close() when finished to release any remaining read-only file descriptors.
func NewSignalCursor(
	pool *ReaderPool,
	sig *SignalEntry,
	winMinInc int64,
	winMaxInc int64,
	computeDigest bool,
) (*SignalCursor, error) {
	sc := &SignalCursor{
		sig:       sig,
		winMinInc: winMinInc,
		winMaxInc: winMaxInc,
	}
	if computeDigest {
		sc.digest = NewDigestAccumulator()
	}
	if winMinInc > winMaxInc {
		return sc, nil
	}

	for _, ref := range sig.Files {
		if ref.MaxTime < winMinInc || ref.MinTime > winMaxInc {
			continue
		}
		allEntries, tombs, err := pool.LookupEntriesAndTombstones(ref.File, sig.Parsed.CompositeKey)
		if err != nil {
			sc.Close()
			return nil, err
		}
		if len(allEntries) == 0 {
			continue
		}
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
		// Copy only the window slice so we never pin multi-day shard index arrays in Go RAM.
		winEntries := make([]tsm1.IndexEntry, endIdx-startIdx)
		copy(winEntries, allEntries[startIdx:endIdx])
		cur := &fileBlockCursor{
			file:       ref.File,
			entries:    winEntries,
			tombstones: tombs,
			idx:        0,
		}
		sc.allCursors = append(sc.allCursors, cur)
		sc.bHeap = append(sc.bHeap, cur)
	}
	if len(sc.bHeap) > 0 {
		heap.Init(&sc.bHeap)
	}
	return sc, nil
}

// NewSignalCursorsBatch opens pull-based streaming cursors for a group of co-sampled signals over
// [winMinInc, winMaxInc] by iterating file-outer / signal-inner so each TSM file's index is opened
// and parsed ONCE per group instead of once per signal (eliminating LRU thrashing and keeping
// ReaderPool RAM under ~60 MiB even on 807-file 1 kHz shards).
func NewSignalCursorsBatch(
	pool *ReaderPool,
	signals []*SignalEntry,
	winMinInc int64,
	winMaxInc int64,
	computeDigest bool,
) ([]*SignalCursor, error) {
	cursors := make([]*SignalCursor, len(signals))
	for i, sig := range signals {
		sc := &SignalCursor{
			sig:       sig,
			winMinInc: winMinInc,
			winMaxInc: winMaxInc,
		}
		if computeDigest {
			sc.digest = NewDigestAccumulator()
		}
		cursors[i] = sc
	}
	if winMinInc > winMaxInc || len(signals) == 0 {
		return cursors, nil
	}

	// Group overlapping (signal index) references by distinct FileMeta.ID.
	type fileGroup struct {
		file   *FileMeta
		sigIdx []int
	}
	byFile := make(map[int]*fileGroup, 64)
	var fileOrder []*fileGroup
	for i, sig := range signals {
		for _, ref := range sig.Files {
			if ref.MaxTime < winMinInc || ref.MinTime > winMaxInc {
				continue
			}
			fg, ok := byFile[ref.File.ID]
			if !ok {
				fg = &fileGroup{file: ref.File}
				byFile[ref.File.ID] = fg
				fileOrder = append(fileOrder, fg)
			}
			fg.sigIdx = append(fg.sigIdx, i)
		}
	}

	// Sort files deterministically by priority so lookup order is cache-friendly.
	sort.Slice(fileOrder, func(i, j int) bool {
		return fileOrder[i].file.Priority < fileOrder[j].file.Priority
	})

	for _, fg := range fileOrder {
		for _, i := range fg.sigIdx {
			sig := signals[i]
			allEntries, tombs, err := pool.LookupEntriesAndTombstones(fg.file, sig.Parsed.CompositeKey)
			if err != nil {
				for _, c := range cursors {
					c.Close()
				}
				return nil, err
			}
			if len(allEntries) == 0 {
				continue
			}
			startIdx := sort.Search(len(allEntries), func(k int) bool {
				return allEntries[k].MaxTime >= winMinInc
			})
			if startIdx >= len(allEntries) || allEntries[startIdx].MinTime > winMaxInc {
				continue
			}
			endIdx := startIdx
			for endIdx < len(allEntries) && allEntries[endIdx].MinTime <= winMaxInc {
				endIdx++
			}
			winEntries := make([]tsm1.IndexEntry, endIdx-startIdx)
			copy(winEntries, allEntries[startIdx:endIdx])
			cur := &fileBlockCursor{
				file:       fg.file,
				entries:    winEntries,
				tombstones: tombs,
				idx:        0,
			}
			cursors[i].allCursors = append(cursors[i].allCursors, cur)
			cursors[i].bHeap = append(cursors[i].bHeap, cur)
		}
	}

	for _, sc := range cursors {
		if len(sc.bHeap) > 0 {
			heap.Init(&sc.bHeap)
		}
	}
	return cursors, nil
}

// Close closes any open file handles held by this cursor.
func (sc *SignalCursor) Close() {
	if sc.closed {
		return
	}
	sc.closed = true
	for _, c := range sc.allCursors {
		c.closeFile()
		c.entries = nil
		c.tombstones = nil
	}
	sc.allCursors = nil
	sc.bHeap = nil
	sc.pHeap = nil
	sc.isoBuf = nil
	sc.isoMode = 0
	sc.isoPos = 0
	sc.isoLen = 0
}

// Stats returns finalized WindowStats after Advance/Next returns ok=false.
func (sc *SignalCursor) Stats() WindowStats {
	st := sc.stats
	if sc.hasLastFast && sc.lastFastTs >= st.MaxNs {
		st.MaxNs = sc.lastFastTs
		st.LastPoint = SamplePoint{
			TsNs:  sc.lastFastTs,
			Type:  sc.lastFastTyp,
			F64:   sc.lastFastF64,
			I64:   sc.lastFastI64,
			Valid: true,
		}
	}
	st.DuplicateDropped = st.RawCount - st.DedupCount
	if sc.digest != nil && st.DedupCount > 0 {
		st.SHA256 = sc.digest.SumHex()
	}
	return st
}

func (sc *SignalCursor) advanceBlockCursor(cur *fileBlockCursor) {
	cur.idx++
	if cur.idx < len(cur.entries) {
		heap.Push(&sc.bHeap, cur)
	} else {
		cur.closeFile()
		cur.entries = nil
		cur.tombstones = nil
	}
}

// Next returns the next chronologically sorted, LWW-deduplicated SamplePoint.
func (sc *SignalCursor) Next() (SamplePoint, bool, error) {
	ok, err := sc.Advance()
	if !ok || err != nil {
		return SamplePoint{}, ok, err
	}
	return SamplePoint{
		TsNs:  sc.CurTs,
		Type:  sc.CurType,
		F64:   sc.CurF64,
		I64:   sc.CurI64,
		Bool:  sc.CurBool,
		Text:  sc.CurText,
		Valid: true,
	}, true, nil
}

// Advance positions CurTs/CurF64/CurI64/CurBool/CurText at the next chronologically sorted,
// LWW-deduplicated sample with zero 64-byte pointer-bearing struct copies on the hot float/int path.
func (sc *SignalCursor) Advance() (bool, error) {
	for {
		// 1a. Ultra-fast isolated float64 array drain (zero SamplePoint alloc, zero GC write barriers!)
		if sc.isoMode == 1 {
			idx := sc.isoPos
			ts := sc.isoFloats.Timestamps[idx]
			fv := sc.isoFloats.Values[idx]
			sc.isoPos = idx + 1
			if sc.isoPos >= sc.isoLen {
				sc.isoMode = 0
				sc.isoPos = 0
				sc.isoLen = 0
			}
			sc.CurTs = ts
			sc.CurF64 = fv
			sc.CurType = ValueTypeFloat
			sc.stats.RawCount++
			if sc.stats.DedupCount == 0 {
				sc.stats.MinNs = ts
				sc.stats.MaxNs = ts
				sc.stats.FirstPoint = SamplePoint{TsNs: ts, Type: ValueTypeFloat, F64: fv, Valid: true}
			} else if ts > sc.stats.MaxNs {
				sc.stats.MaxNs = ts
			}
			sc.stats.DedupCount++
			sc.hasLastFast = true
			sc.lastFastTs = ts
			sc.lastFastF64 = fv
			sc.lastFastTyp = ValueTypeFloat
			if sc.digest != nil {
				sc.digest.AddFloat(ts, fv)
			}
			return true, nil
		}

		// 1b. Ultra-fast isolated int64 array drain
		if sc.isoMode == 2 {
			idx := sc.isoPos
			ts := sc.isoInts.Timestamps[idx]
			iv := sc.isoInts.Values[idx]
			sc.isoPos = idx + 1
			if sc.isoPos >= sc.isoLen {
				sc.isoMode = 0
				sc.isoPos = 0
				sc.isoLen = 0
			}
			sc.CurTs = ts
			sc.CurI64 = iv
			sc.CurType = ValueTypeInt
			sc.stats.RawCount++
			if sc.stats.DedupCount == 0 {
				sc.stats.MinNs = ts
				sc.stats.MaxNs = ts
				sc.stats.FirstPoint = SamplePoint{TsNs: ts, Type: ValueTypeInt, I64: iv, Valid: true}
			} else if ts > sc.stats.MaxNs {
				sc.stats.MaxNs = ts
			}
			sc.stats.DedupCount++
			sc.hasLastFast = true
			sc.lastFastTs = ts
			sc.lastFastI64 = iv
			sc.lastFastTyp = ValueTypeInt
			if sc.digest != nil {
				sc.digest.AddInt(ts, iv)
			}
			return true, nil
		}

		// 1c. Generic isolated SamplePoint drain (bool, text, uint64)
		if sc.isoMode == 3 {
			pt := sc.isoBuf[sc.isoPos]
			sc.isoPos++
			if sc.isoPos >= len(sc.isoBuf) {
				sc.scratch.putPointBuf(sc.isoBuf)
				sc.isoBuf = nil
				sc.isoPos = 0
				sc.isoMode = 0
			}
			sc.CurTs = pt.TsNs
			sc.CurType = pt.Type
			sc.CurF64 = pt.F64
			sc.CurI64 = pt.I64
			sc.CurBool = pt.Bool
			sc.CurText = pt.Text
			sc.hasLastFast = false
			sc.stats.RawCount++
			sc.stats.observePoint(pt)
			if sc.digest != nil {
				sc.digest.Add(pt)
			}
			return true, nil
		}

		// 2. If pHeap has a ready point strictly earlier than next unread block (or bHeap empty), pop it!
		if len(sc.pHeap) > 0 && (len(sc.bHeap) == 0 || sc.pHeap[0].points[sc.pHeap[0].pos].TsNs < sc.bHeap[0].cur().MinTime) {
			pt := sc.popMergedPoint()
			sc.CurTs = pt.TsNs
			sc.CurType = pt.Type
			sc.CurF64 = pt.F64
			sc.CurI64 = pt.I64
			sc.CurBool = pt.Bool
			sc.CurText = pt.Text
			sc.hasLastFast = false
			sc.stats.observePoint(pt)
			if sc.digest != nil {
				sc.digest.Add(pt)
			}
			return true, nil
		}

		// 3. Nothing left in either heap -> done!
		if len(sc.bHeap) == 0 {
			return false, nil
		}

		// 4. Pop next TSM block from bHeap, CRC32-verify, byte-dedup lower-priority twins, and decode!
		cur := heap.Pop(&sc.bHeap).(*fileBlockCursor)
		entry := *cur.cur()
		crcHigh, rawHighView, err := cur.readAndVerifyCRC(sc.sig.Parsed.CompositeKey, &entry)
		if err != nil {
			return false, err
		}
		if cap(sc.highCopy) < len(rawHighView) {
			sc.highCopy = make([]byte, len(rawHighView))
		} else {
			sc.highCopy = sc.highCopy[:len(rawHighView)]
		}
		copy(sc.highCopy, rawHighView)
		rawHigh := sc.highCopy

		sc.stats.BlocksVerified++
		sc.stats.LogicalTSMBytes += int64(entry.Size)

		fullInWindow := entry.MinTime >= sc.winMinInc && entry.MaxTime <= sc.winMaxInc
		curTombstones := cur.tombstones
		highHasTomb := overlapsTombstones(entry.MinTime, entry.MaxTime, curTombstones)
		sc.advanceBlockCursor(cur)

		// Skip byte-identical lower-priority duplicate blocks in O(1)
		cachedBlockCount := -1
		if fullInWindow && !highHasTomb {
			var deferred []*fileBlockCursor
			for len(sc.bHeap) > 0 {
				cand := sc.bHeap[0]
				ce := cand.cur()
				if ce.MinTime != entry.MinTime || ce.MaxTime != entry.MaxTime || ce.Size != entry.Size {
					break
				}
				cand = heap.Pop(&sc.bHeap).(*fileBlockCursor)
				if overlapsTombstones(ce.MinTime, ce.MaxTime, cand.tombstones) {
					deferred = append(deferred, cand)
					continue
				}
				crcLow, rawLow, err := cand.readAndVerifyCRC(sc.sig.Parsed.CompositeKey, ce)
				if err != nil {
					return false, err
				}
				sc.stats.BlocksVerified++
				if crcLow == crcHigh && bytes.Equal(rawLow, rawHigh) {
					if cachedBlockCount < 0 {
						n, err := tsm1.BlockCount(rawHigh)
						if err != nil {
							return false, fmt.Errorf("BlockCount %s: %w", cur.file.Path, err)
						}
						cachedBlockCount = n
					}
					sc.stats.RawCount += int64(cachedBlockCount)
					sc.stats.BlocksDeduped++
					sc.advanceBlockCursor(cand)
				} else {
					deferred = append(deferred, cand)
				}
			}
			for _, d := range deferred {
				de := *d.cur()
				_, rawD, err := d.readAndVerifyCRC(sc.sig.Parsed.CompositeKey, &de)
				if err != nil {
					return false, err
				}
				if overlapsTombstones(de.MinTime, de.MaxTime, d.tombstones) {
					sc.stats.BlocksVerified++
				}
				sc.stats.LogicalTSMBytes += int64(de.Size)
				pts, asc, err := decodeBlockFiltered(rawD, sc.sig.Parsed.ValueType, sc.winMinInc, sc.winMaxInc, d.tombstones, &sc.scratch)
				if err != nil {
					return false, fmt.Errorf("decode %s: %w", d.file.Path, err)
				}
				if !asc {
					sort.SliceStable(pts, func(i, j int) bool { return pts[i].TsNs < pts[j].TsNs })
				}
				if len(pts) > 0 {
					sc.pHeap.pushTyped(&decodedStream{priority: d.file.Priority, points: pts})
				} else {
					sc.scratch.putPointBuf(pts)
				}
				sc.advanceBlockCursor(d)
			}
		}

		isolated := len(sc.pHeap) == 0 && fullInWindow && !highHasTomb &&
			(len(sc.bHeap) == 0 || entry.MaxTime < sc.bHeap[0].cur().MinTime)

		// Ultra-fast zero-copy decode directly into typed FloatArray / IntegerArray when isolated!
		if isolated && len(rawHigh) > 0 {
			switch rawHigh[0] {
			case tsm1.BlockFloat64:
				if err := tsm1.DecodeFloatArrayBlock(rawHigh, &sc.isoFloats); err != nil {
					return false, fmt.Errorf("decode float %s: %w", cur.file.Path, err)
				}
				ts := sc.isoFloats.Timestamps
				if len(ts) == 0 {
					continue
				}
				asc := true
				for i := 1; i < len(ts); i++ {
					if ts[i] <= ts[i-1] {
						asc = false
						break
					}
				}
				if asc {
					sc.isoMode = 1
					sc.isoPos = 0
					sc.isoLen = len(ts)
					continue
				}
			case tsm1.BlockInteger:
				if err := tsm1.DecodeIntegerArrayBlock(rawHigh, &sc.isoInts); err != nil {
					return false, fmt.Errorf("decode int %s: %w", cur.file.Path, err)
				}
				ts := sc.isoInts.Timestamps
				if len(ts) == 0 {
					continue
				}
				asc := true
				for i := 1; i < len(ts); i++ {
					if ts[i] <= ts[i-1] {
						asc = false
						break
					}
				}
				if asc {
					sc.isoMode = 2
					sc.isoPos = 0
					sc.isoLen = len(ts)
					continue
				}
			}
		}

		pts, asc, err := decodeBlockFiltered(rawHigh, sc.sig.Parsed.ValueType, sc.winMinInc, sc.winMaxInc, curTombstones, &sc.scratch)
		if err != nil {
			return false, fmt.Errorf("decode %s: %w", cur.file.Path, err)
		}
		if len(pts) == 0 {
			sc.scratch.putPointBuf(pts)
			continue
		}
		if isolated && asc {
			sc.isoBuf = pts
			sc.isoPos = 0
			sc.isoMode = 3
			continue
		}
		if !asc {
			sort.SliceStable(pts, func(i, j int) bool { return pts[i].TsNs < pts[j].TsNs })
		}
		sc.pHeap.pushTyped(&decodedStream{priority: cur.file.Priority, points: pts})
	}
}

func (sc *SignalCursor) popMergedPoint() SamplePoint {
	top := sc.pHeap[0]
	winner := top.points[top.pos]
	sc.stats.RawCount++
	top.pos++
	if top.pos < len(top.points) {
		sc.pHeap.siftDown0()
	} else {
		_ = sc.pHeap.popTyped()
		sc.scratch.putPointBuf(top.points)
	}

	hadConflict := false
	for len(sc.pHeap) > 0 && sc.pHeap[0].points[sc.pHeap[0].pos].TsNs == winner.TsNs {
		dupStream := sc.pHeap[0]
		dupPt := dupStream.points[dupStream.pos]
		sc.stats.RawCount++
		if !ValuesEqual(winner, dupPt) {
			hadConflict = true
		}
		dupStream.pos++
		if dupStream.pos < len(dupStream.points) {
			sc.pHeap.siftDown0()
		} else {
			_ = sc.pHeap.popTyped()
			sc.scratch.putPointBuf(dupStream.points)
		}
	}
	if hadConflict {
		sc.stats.LWWConflicts++
	}
	return winner
}
