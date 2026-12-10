package store

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/bal-r/tsm2timescale/internal/diskguard"
	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

// InsertQuarantined idempotently records out-of-bounds samples into <schema>.quarantined_samples.
func (s *Store) InsertQuarantined(ctx context.Context, records []QuarantinedRecord) (int, error) {
	inserted := 0
	qTbl := s.tbl("quarantined_samples")
	qSQL := fmt.Sprintf(`
		INSERT INTO %s (
			bucket_name, measurement, tags, field_name, raw_ns, value_type, value_text, reason
		)
		SELECT $1, $2, $3::jsonb, $4, $5, $6, $7, $8
		WHERE NOT EXISTS (
			SELECT 1 FROM %s
			WHERE bucket_name = $1
			  AND measurement = $2
			  AND tags        = $3::jsonb
			  AND field_name  = $4
			  AND raw_ns      = $5
			  AND value_type  = $6
		)
	`, qTbl, qTbl)

	for _, r := range records {
		tag, err := s.Pool.Exec(ctx, qSQL,
			r.BucketName, r.Measurement, string(r.TagsJSON), r.FieldName,
			r.RawNs, r.ValueType, r.ValueText, r.Reason,
		)
		if err != nil {
			return inserted, fmt.Errorf("insert quarantined sample (%s/%s raw_ns=%d): %w", r.BucketName, r.FieldName, r.RawNs, err)
		}
		inserted += int(tag.RowsAffected())
	}
	return inserted, nil
}

// LoadSealedSignalsForDay returns signal_ids already sealed in migration_ledger for (bucketName, dayStart).
func (s *Store) LoadSealedSignalsForDay(ctx context.Context, bucketName string, dayStart time.Time) (map[int32]bool, error) {
	rows, err := s.Pool.Query(ctx, fmt.Sprintf(`
		SELECT signal_id
		FROM %s
		WHERE bucket_name = $1 AND day_start = $2 AND sealed = true
	`, s.tbl("migration_ledger")), bucketName, dayStart)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	sealed := make(map[int32]bool)
	for rows.Next() {
		var id int32
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		sealed[id] = true
	}
	return sealed, rows.Err()
}

// WideBucketMigrationStats reports cumulative counts for one migrated bucket.
type WideBucketMigrationStats struct {
	RawPoints      int64
	DedupPoints    int64
	WideRows       int64
	LWWConflicts   int64
	ALPExceptions  int64
	BlocksVerified int64
	BlocksDeduped  int64
	DaysProcessed  int
	DaysSkipped    int
	Duration       time.Duration
}

type valueExceptionRow struct {
	signalID int32
	ts       time.Time
	tsNs     int16
	val      float64
}

// sigHead tracks the next pending point for one signal cursor inside the wide join.
type sigHead struct {
	slotIdx int
	cur     *tsmscan.SignalCursor
}

type wideJoinHeap []*sigHead

func (h *wideJoinHeap) push(x *sigHead) {
	*h = append(*h, x)
	a := *h
	i := len(a) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if a[i].cur.CurTs >= a[p].cur.CurTs {
			break
		}
		a[i], a[p] = a[p], a[i]
		i = p
	}
}

func (h *wideJoinHeap) pop() *sigHead {
	a := *h
	n := len(a) - 1
	top := a[0]
	a[0] = a[n]
	a[n] = nil
	*h = a[:n]
	if n > 1 {
		h.siftDown0()
	}
	return top
}

func (h *wideJoinHeap) siftDown0() {
	a := *h
	n := len(a)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		s := l
		if r := l + 1; r < n && a[r].cur.CurTs < a[l].cur.CurTs {
			s = r
		}
		if a[s].cur.CurTs >= a[i].cur.CurTs {
			break
		}
		a[i], a[s] = a[s], a[i]
		i = s
	}
}

type wideWorkUnit struct {
	plan       *WideMeasurementPlan
	dayStartNs int64
}

// MigrateBucketWide migrates all measurements of one bucket in parallel across independent
// (measurement, UTC day) units using lock-free chunk-direct PGCOPY binary streaming, ALP scaled
// integers, dictionary-encoded low-cardinality text, and in-flight 1m/1h rollups.
func (s *Store) MigrateBucketWide(
	ctx context.Context,
	plans []*WideMeasurementPlan,
	sd *StringDict,
	activeDays []int64,
	workers int,
	diskGuardPath string,
	minFreeGiB float64,
	skipRollups bool,
) (WideBucketMigrationStats, error) {
	t0 := time.Now()
	var total WideBucketMigrationStats
	if len(plans) == 0 || len(activeDays) == 0 {
		return total, nil
	}

	const dayNs = int64(24 * time.Hour)

	var units []wideWorkUnit
	allSparseMultiDay := true
	for _, plan := range plans {
		if plan.ChunkDuration <= 24*time.Hour {
			allSparseMultiDay = false
		}
		for _, dayStartNs := range activeDays {
			dayEndInc := dayStartNs + dayNs - 1
			overlaps := false
			for _, gp := range plan.Groups {
				for _, sig := range gp.Signals {
					if sig.MaxTime < dayStartNs || sig.MinTime > dayEndInc {
						continue
					}
					for _, ref := range sig.Files {
						if ref.MaxTime >= dayStartNs && ref.MinTime <= dayEndInc {
							overlaps = true
							break
						}
					}
					if overlaps {
						break
					}
				}
				if overlaps {
					break
				}
			}
			if overlaps {
				units = append(units, wideWorkUnit{plan: plan, dayStartNs: dayStartNs})
			}
		}
	}

	if len(units) == 0 {
		return total, nil
	}
	if workers < 1 {
		workers = 4
	}
	// Multi-day (>24h) sparse chunks share chunks across days; run sequentially to avoid lock contention.
	if allSparseMultiDay {
		workers = 1
	}
	if workers > len(units) {
		workers = len(units)
	}

	// Pre-create all chunk tables sequentially upfront so concurrent workers COPY directly into
	// disjoint _timescaledb_internal._hyper_*_chunk tables with zero parent-hypertable contention.
	chunkMap := make(map[string]string)
	for _, u := range units {
		cd := u.plan.ChunkDuration
		if cd <= 0 {
			cd = 24 * time.Hour
		}
		if cd > 24*time.Hour {
			continue
		}
		numSlices := int((24 * time.Hour) / cd)
		for si := 0; si < numSlices; si++ {
			sNs := u.dayStartNs + int64(si)*int64(cd)
			key := fmt.Sprintf("%s|%d", u.plan.TableName, sNs)
			if _, ok := chunkMap[key]; ok {
				continue
			}
			s0 := time.Unix(0, sNs).UTC()
			s1 := s0.Add(cd)
			sj := fmt.Sprintf(`{"ts":["%s","%s"]}`, s0.Format(time.RFC3339), s1.Format(time.RFC3339))
			var sch, tbl string
			err := s.Pool.QueryRow(ctx, `
				SELECT schema_name, table_name
				FROM _timescaledb_functions.create_chunk(format('%I.%I', $1::text, $2::text)::regclass, $3::jsonb)
			`, s.Schema, u.plan.TableName, sj).Scan(&sch, &tbl)
			if err != nil {
				err2 := s.Pool.QueryRow(ctx, `
					SELECT chunk_schema, chunk_name
					FROM timescaledb_information.chunks
					WHERE hypertable_schema = $1 AND hypertable_name = $2
					  AND range_start <= $3 AND range_end > $3
					LIMIT 1
				`, s.Schema, u.plan.TableName, s0).Scan(&sch, &tbl)
				if err2 != nil {
					return total, fmt.Errorf("precreate chunk %s.%s [%s]: %w / %v", s.Schema, u.plan.TableName, s0.Format(time.RFC3339), err, err2)
				}
			}
			chunkMap[key] = fmt.Sprintf("%s.%s", pgx.Identifier{sch}.Sanitize(), pgx.Identifier{tbl}.Sanitize())
		}
	}
	if !skipRollups {
		seenR1m := make(map[int64]bool)
		seenR1h := make(map[int64]bool)
		const d30 = int64(30 * 24 * time.Hour)
		const d90 = int64(90 * 24 * time.Hour)
		r1mRel := s.tbl("rollup_1m")
		r1hRel := s.tbl("rollup_1h")
		for _, dayStartNs := range activeDays {
			b30 := (dayStartNs / d30) * d30
			if !seenR1m[b30] {
				seenR1m[b30] = true
				s0 := time.Unix(0, b30).UTC()
				s1 := s0.Add(30 * 24 * time.Hour)
				sj := fmt.Sprintf(`{"bucket":["%s","%s"]}`, s0.Format(time.RFC3339), s1.Format(time.RFC3339))
				_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`SELECT _timescaledb_functions.create_chunk('%s'::regclass, $1::jsonb)`, r1mRel), sj)
			}
			b90 := (dayStartNs / d90) * d90
			if !seenR1h[b90] {
				seenR1h[b90] = true
				s0 := time.Unix(0, b90).UTC()
				s1 := s0.Add(90 * 24 * time.Hour)
				sj := fmt.Sprintf(`{"bucket":["%s","%s"]}`, s0.Format(time.RFC3339), s1.Format(time.RFC3339))
				_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`SELECT _timescaledb_functions.create_chunk('%s'::regclass, $1::jsonb)`, r1hRel), sj)
			}
		}
	}

	// Bounded TSMReader index pool: NewSignalCursorsBatch visits file-outer/signal-inner so each worker
	// only pins 1 TSMReader at a time, keeping index memory flat even on 800+ file shards.
	pool := tsmscan.NewReaderPool(8)
	defer func() { _ = pool.Close() }()

	workCh := make(chan wideWorkUnit, len(units))
	for _, u := range units {
		workCh <- u
	}
	close(workCh)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		firstErr  error
		completed int64
	)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for u := range workCh {
				if ctx.Err() != nil {
					return
				}
				freeGiB, derr := diskguard.Check(diskGuardPath, minFreeGiB)
				if derr != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = derr
					}
					mu.Unlock()
					cancel()
					return
				}

				uStats, skipped, err := s.migrateMeasurementDay(ctx, pool, sd, u.plan, u.dayStartNs, chunkMap, skipRollups)
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("%s/%s day %s: %w", u.plan.BucketName, u.plan.Measurement, time.Unix(0, u.dayStartNs).UTC().Format("2006-01-02"), err)
					}
					mu.Unlock()
					cancel()
					return
				}

				doneNum := atomic.AddInt64(&completed, 1)
				mu.Lock()
				if skipped {
					total.DaysSkipped++
				} else {
					total.DaysProcessed++
					total.RawPoints += uStats.RawPoints
					total.DedupPoints += uStats.DedupPoints
					total.WideRows += uStats.WideRows
					total.LWWConflicts += uStats.LWWConflicts
					total.ALPExceptions += uStats.ALPExceptions
					total.BlocksVerified += uStats.BlocksVerified
					total.BlocksDeduped += uStats.BlocksDeduped
				}
				mu.Unlock()

				if !skipped && (uStats.DedupPoints >= 100_000 || doneNum%25 == 0 || doneNum == int64(len(units))) {
					rateM := 0.0
					if uStats.Duration.Seconds() > 0 {
						rateM = float64(uStats.DedupPoints) / uStats.Duration.Seconds() / 1e6
					}
					log.Printf(
						"  [%s/%s %d/%d %s] pts=%d wide_rows=%d (%.1fx collapse) exc=%d dur=%.2fs (%.2fM pts/s) free=%.2f GiB",
						u.plan.BucketName,
						u.plan.Measurement,
						doneNum,
						len(units),
						time.Unix(0, u.dayStartNs).UTC().Format("2006-01-02"),
						uStats.DedupPoints,
						uStats.WideRows,
						float64(uStats.DedupPoints)/math.Max(1, float64(uStats.WideRows)),
						uStats.ALPExceptions,
						uStats.Duration.Seconds(),
						rateM,
						freeGiB,
					)
				}
			}
		}()
	}

	wg.Wait()
	total.Duration = time.Since(t0)
	if firstErr != nil {
		return total, firstErr
	}
	return total, nil
}

func (s *Store) migrateMeasurementDay(
	ctx context.Context,
	pool *tsmscan.ReaderPool,
	sd *StringDict,
	plan *WideMeasurementPlan,
	dayStartNs int64,
	chunkMap map[string]string,
	skipRollups bool,
) (WideBucketMigrationStats, bool, error) {
	t0 := time.Now()
	const (
		dayNs = int64(24 * time.Hour)
		minNs = int64(time.Minute)
		hrNs  = int64(time.Hour)
	)
	dayEndInc := dayStartNs + dayNs - 1
	dayStart := time.Unix(0, dayStartNs).UTC()

	sealedMap, err := s.LoadSealedSignalsForDay(ctx, plan.BucketName, dayStart)
	if err != nil {
		return WideBucketMigrationStats{}, false, fmt.Errorf("load sealed ledger: %w", err)
	}

	type activeGroup struct {
		seriesGroupID int32
		signals       []*tsmscan.SignalEntry
		colIndex      []int
	}
	var pendingGroups []activeGroup
	for _, gp := range plan.Groups {
		var pSigs []*tsmscan.SignalEntry
		var pCols []int
		for i, sig := range gp.Signals {
			if sealedMap[sig.SignalID] {
				continue
			}
			if sig.MaxTime < dayStartNs || sig.MinTime > dayEndInc {
				continue
			}
			overlaps := false
			for _, ref := range sig.Files {
				if ref.MaxTime >= dayStartNs && ref.MinTime <= dayEndInc {
					overlaps = true
					break
				}
			}
			if overlaps {
				pSigs = append(pSigs, sig)
				pCols = append(pCols, gp.ColIndex[i])
			}
		}
		if len(pSigs) > 0 {
			pendingGroups = append(pendingGroups, activeGroup{
				seriesGroupID: gp.SeriesGroupID,
				signals:       pSigs,
				colIndex:      pCols,
			})
		}
	}
	if len(pendingGroups) == 0 {
		return WideBucketMigrationStats{}, true, nil
	}

	copyCols := make([]string, 0, 3+len(plan.Columns))
	copyCols = append(copyCols, `"ts"`, `"ts_ns"`, `"series_group_id"`)
	for _, col := range plan.Columns {
		copyCols = append(copyCols, pgx.Identifier{col.ColumnName}.Sanitize())
	}
	copyColsJoined := strings.Join(copyCols, ", ")
	totalCols := int16(3 + len(plan.Columns))

	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return WideBucketMigrationStats{}, false, fmt.Errorf("acquire pgx conn: %w", err)
	}
	defer conn.Release()
	_, _ = conn.Exec(ctx, "SET work_mem = '512MB'")

	chunkDur := plan.ChunkDuration
	if chunkDur <= 0 {
		chunkDur = 24 * time.Hour
	}
	useChunkDirect := chunkDur <= 24*time.Hour

	type activeChunkStream struct {
		sliceIdx  int
		targetRel string
		startedAt time.Time
		tx        pgx.Tx
		pw        *io.PipeWriter
		bc        *BinaryCopyWriter
		copyDone  chan error
		hasRows   bool
	}
	var curStream *activeChunkStream
	var pendingComp chan error
	truncatedChunks := make(map[string]bool)

	waitPendingCompress := func() error {
		if pendingComp == nil {
			return nil
		}
		err := <-pendingComp
		pendingComp = nil
		return err
	}

	abortStream := func(cerr error) {
		if curStream != nil {
			_ = curStream.pw.CloseWithError(cerr)
			<-curStream.copyDone
			_ = curStream.tx.Rollback(ctx)
			curStream = nil
		}
		_ = waitPendingCompress()
	}

	commitAndCompressStream := func() error {
		if curStream == nil {
			return nil
		}
		st := curStream
		curStream = nil
		finErr := st.bc.Finish()
		_ = st.pw.CloseWithError(finErr)
		copyErr := <-st.copyDone
		if finErr != nil {
			_ = st.tx.Rollback(ctx)
			_ = waitPendingCompress()
			return fmt.Errorf("binary COPY finish (%s): %w", st.targetRel, finErr)
		}
		if copyErr != nil {
			_ = st.tx.Rollback(ctx)
			_ = waitPendingCompress()
			return fmt.Errorf("binary COPY (%s): %w", st.targetRel, copyErr)
		}
		if err := st.tx.Commit(ctx); err != nil {
			_ = waitPendingCompress()
			return fmt.Errorf("commit chunk tx (%s): %w", st.targetRel, err)
		}
		if useChunkDirect && st.hasRows {
			// Keep at most 1 background compress_chunk in flight per worker to overlap
			// compression with the next slice's COPY while bounding uncompressed disk footprint.
			if err := waitPendingCompress(); err != nil {
				return err
			}
			if chunkDur < 24*time.Hour {
				doneCh := make(chan error, 1)
				pendingComp = doneCh
				target := st.targetRel
				sliceIdx := st.sliceIdx
				copyDur := time.Since(st.startedAt)
				go func() {
					cConn, aerr := s.Pool.Acquire(ctx)
					if aerr != nil {
						doneCh <- fmt.Errorf("acquire compress conn (%s): %w", target, aerr)
						return
					}
					defer cConn.Release()
					_, _ = cConn.Exec(ctx, "SET work_mem = '512MB'")
					tComp := time.Now()
					if _, cerr := cConn.Exec(ctx, `SELECT compress_chunk($1::regclass, if_not_compressed => true)`, target); cerr != nil {
						doneCh <- fmt.Errorf("compress_chunk(%s): %w", target, cerr)
						return
					}
					log.Printf("    [%s/%s %s slice=%02d] chunk=%s copy=%.1fs compress=%.1fs (async)",
						plan.BucketName, plan.Measurement, dayStart.Format("2006-01-02"), sliceIdx,
						target, copyDur.Seconds(), time.Since(tComp).Seconds())
					doneCh <- nil
				}()
			} else {
				if _, err := conn.Exec(ctx, `SELECT compress_chunk($1::regclass, if_not_compressed => true)`, st.targetRel); err != nil {
					return fmt.Errorf("compress_chunk(%s): %w", st.targetRel, err)
				}
			}
		}
		return nil
	}

	ensureStreamForTs := func(tsNs int64) (*BinaryCopyWriter, error) {
		sliceIdx := 0
		if useChunkDirect {
			sliceIdx = int((tsNs - dayStartNs) / int64(chunkDur))
			if sliceIdx < 0 {
				sliceIdx = 0
			}
		}
		if curStream != nil && curStream.sliceIdx == sliceIdx {
			curStream.hasRows = true
			return curStream.bc, nil
		}
		if curStream != nil {
			if err := commitAndCompressStream(); err != nil {
				return nil, err
			}
		}

		targetRel := s.tbl(plan.TableName)
		needTruncateInTx := false
		if useChunkDirect {
			sNs := dayStartNs + int64(sliceIdx)*int64(chunkDur)
			key := fmt.Sprintf("%s|%d", plan.TableName, sNs)
			if cr, ok := chunkMap[key]; ok {
				targetRel = cr
			}
			// Idempotency on resume of an unsealed day: decompress outside tx, then TRUNCATE inside
			// the COPY transaction so Postgres engages TABLE_INSERT_SKIP_WAL when wal_level=minimal.
			if !truncatedChunks[targetRel] {
				truncatedChunks[targetRel] = true
				needTruncateInTx = true
				_, _ = conn.Exec(ctx, `SELECT decompress_chunk($1::regclass, if_compressed => true)`, targetRel)
			}
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("begin chunk tx (%s): %w", targetRel, err)
		}
		if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = off"); err != nil {
			_ = tx.Rollback(ctx)
			return nil, err
		}
		if needTruncateInTx {
			if _, err := tx.Exec(ctx, "TRUNCATE "+targetRel); err != nil {
				_ = tx.Rollback(ctx)
				return nil, fmt.Errorf("truncate unsealed chunk %s: %w", targetRel, err)
			}
		}

		copySQL := fmt.Sprintf("COPY %s (%s) FROM STDIN WITH (FORMAT binary)", targetRel, copyColsJoined)
		pr, pw := io.Pipe()
		copyDone := make(chan error, 1)
		go func() {
			_, cerr := tx.Conn().PgConn().CopyFrom(ctx, pr, copySQL)
			_ = pr.CloseWithError(cerr)
			copyDone <- cerr
		}()
		bc := NewBinaryCopyWriter(pw)
		curStream = &activeChunkStream{
			sliceIdx:  sliceIdx,
			targetRel: targetRel,
			startedAt: time.Now(),
			tx:        tx,
			pw:        pw,
			bc:        bc,
			copyDone:  copyDone,
			hasRows:   true,
		}
		return bc, nil
	}

	var (
		dayStats     WideBucketMigrationStats
		rollup1mRows []rollupAcc
		rollup1hRows []rollupAcc
		exceptions   []valueExceptionRow
		ledgerBatch  []struct {
			sig   *tsmscan.SignalEntry
			stats tsmscan.WindowStats
		}
	)

	numPhys := len(plan.Columns)
	rowCursors := make([]*tsmscan.SignalCursor, numPhys)
	rowPoppedCols := make([]int, 0, numPhys)
	localDictCache := make(map[string]int16, 32)

	for _, ag := range pendingGroups {
		k := len(ag.signals)
		cursors, cerr := tsmscan.NewSignalCursorsBatch(pool, ag.signals, dayStartNs, dayEndInc, true)
		if cerr != nil {
			abortStream(cerr)
			return WideBucketMigrationStats{}, false, cerr
		}
		var jHeap wideJoinHeap

		closeAll := func() {
			for _, c := range cursors {
				if c != nil {
					c.Close()
				}
			}
		}

		fastHeads := make([]*sigHead, 0, k)
		var fastTs int64
		for i, cur := range cursors {
			ok, nerr := cur.Advance()
			if nerr != nil {
				closeAll()
				abortStream(nerr)
				return WideBucketMigrationStats{}, false, nerr
			}
			if ok {
				jHeap.push(&sigHead{slotIdx: i, cur: cur})
			}
		}
		if len(jHeap) == 0 {
			closeAll()
			continue
		}
		fastTs = jHeap[0].cur.CurTs
		for len(jHeap) > 0 && jHeap[0].cur.CurTs == fastTs {
			fastHeads = append(fastHeads, jHeap.pop())
		}

		cur1m := make([]rollupAcc, k)
		cur1h := make([]rollupAcc, k)
		colToSigID := make([]int32, numPhys)
		for i, sig := range ag.signals {
			cur1m[i].signalID = sig.SignalID
			cur1h[i].signalID = sig.SignalID
			colToSigID[ag.colIndex[i]] = sig.SignalID
		}

		var curMinBkt, curMinEnd int64

		updateRollup := func(slot int, cur *tsmscan.SignalCursor, minBkt int64) {
			if skipRollups || cur.CurType == tsmscan.ValueTypeText {
				return
			}
			c1m := &cur1m[slot]
			if c1m.count > 0 && c1m.bucketNs != minBkt {
				rollup1mRows = append(rollup1mRows, *c1m)
				hrBkt := (c1m.bucketNs / hrNs) * hrNs
				c1h := &cur1h[slot]
				if c1h.count > 0 && c1h.bucketNs != hrBkt {
					rollup1hRows = append(rollup1hRows, *c1h)
					*c1h = rollupAcc{signalID: ag.signals[slot].SignalID, bucketNs: hrBkt}
				} else if c1h.count == 0 {
					c1h.bucketNs = hrBkt
				}
				c1h.foldChild(*c1m)
				*c1m = rollupAcc{signalID: ag.signals[slot].SignalID, bucketNs: minBkt}
			} else if c1m.count == 0 {
				c1m.bucketNs = minBkt
			}
			c1m.addCursor(cur)
		}

		var rowHeads []*sigHead

		for len(fastHeads) > 0 || len(jHeap) > 0 {
			rowHeads = rowHeads[:0]
			var minTs int64

			if len(fastHeads) > 0 && (len(jHeap) == 0 || fastTs <= jHeap[0].cur.CurTs) {
				minTs = fastTs
				rowHeads = append(rowHeads, fastHeads...)
				fastHeads = fastHeads[:0]
				for len(jHeap) > 0 && jHeap[0].cur.CurTs == minTs {
					rowHeads = append(rowHeads, jHeap.pop())
				}
			} else {
				minTs = jHeap[0].cur.CurTs
				for len(jHeap) > 0 && jHeap[0].cur.CurTs == minTs {
					rowHeads = append(rowHeads, jHeap.pop())
				}
			}

			if minTs >= curMinEnd || minTs < curMinBkt {
				curMinBkt = (minTs / minNs) * minNs
				curMinEnd = curMinBkt + minNs
			}
			minBkt := curMinBkt

			rowPoppedCols = rowPoppedCols[:0]
			for _, hd := range rowHeads {
				slot := hd.slotIdx
				ci := ag.colIndex[slot]
				rowCursors[ci] = hd.cur
				rowPoppedCols = append(rowPoppedCols, ci)
				updateRollup(slot, hd.cur, minBkt)
			}

			bc, serr := ensureStreamForTs(minTs)
			if serr != nil {
				closeAll()
				abortStream(serr)
				return WideBucketMigrationStats{}, false, serr
			}

			tsTime, tsRem := tsmscan.SplitUnixNano(minTs)
			bc.BeginRow(totalCols)
			bc.WriteTimestamptz(tsTime)
			bc.WriteInt16(tsRem)
			bc.WriteInt32(ag.seriesGroupID)

			for ci := 0; ci < numPhys; ci++ {
				cur := rowCursors[ci]
				if cur == nil {
					bc.WriteNull()
					continue
				}
				spec := plan.Columns[ci]
				switch spec.StorageType {
				case tsmscan.StorageI64:
					if cur.CurType == tsmscan.ValueTypeInt {
						bc.WriteInt64(cur.CurI64)
					} else {
						if iv, ok := tsmscan.TryEncodeALP(cur.CurF64, spec.ScalePow10); ok {
							bc.WriteInt64(iv)
						} else {
							bc.WriteNull()
							exceptions = append(exceptions, valueExceptionRow{
								signalID: colToSigID[ci],
								ts:       tsTime,
								tsNs:     tsRem,
								val:      cur.CurF64,
							})
							dayStats.ALPExceptions++
						}
					}
				case tsmscan.StorageF32:
					if f32, ok := tsmscan.TryEncodeF32(cur.CurF64); ok {
						bc.WriteFloat32(f32)
					} else {
						bc.WriteNull()
						exceptions = append(exceptions, valueExceptionRow{
							signalID: colToSigID[ci],
							ts:       tsTime,
							tsNs:     tsRem,
							val:      cur.CurF64,
						})
						dayStats.ALPExceptions++
					}
				case tsmscan.StorageF64:
					bc.WriteFloat64(cur.CurF64)
				case tsmscan.StorageBool:
					bc.WriteBool(cur.CurBool)
				case tsmscan.StorageDictI16:
					code, ok := localDictCache[cur.CurText]
					if !ok {
						var derr error
						code, derr = sd.CodeFor(ctx, cur.CurText)
						if derr != nil {
							closeAll()
							abortStream(derr)
							return WideBucketMigrationStats{}, false, derr
						}
						localDictCache[cur.CurText] = code
					}
					bc.WriteInt16(code)
				default:
					bc.WriteText(cur.CurText)
				}
			}

			for _, ci := range rowPoppedCols {
				rowCursors[ci] = nil
			}
			dayStats.WideRows++

			if bc.Err() != nil {
				closeAll()
				abortStream(bc.Err())
				return WideBucketMigrationStats{}, false, bc.Err()
			}

			if len(fastHeads) == 0 {
				var candTs int64
				hasCand := false
				for _, hd := range rowHeads {
					ok, nerr := hd.cur.Advance()
					if nerr != nil {
						closeAll()
						abortStream(nerr)
						return WideBucketMigrationStats{}, false, nerr
					}
					if !ok {
						continue
					}
					t := hd.cur.CurTs
					if !hasCand {
						candTs = t
						hasCand = true
						fastHeads = append(fastHeads, hd)
					} else if t == candTs {
						fastHeads = append(fastHeads, hd)
					} else if t < candTs {
						for _, prev := range fastHeads {
							jHeap.push(prev)
						}
						fastHeads = fastHeads[:0]
						candTs = t
						fastHeads = append(fastHeads, hd)
					} else {
						jHeap.push(hd)
					}
				}
				if hasCand {
					fastTs = candTs
				}
			} else {
				for _, hd := range rowHeads {
					ok, nerr := hd.cur.Advance()
					if nerr != nil {
						closeAll()
						abortStream(nerr)
						return WideBucketMigrationStats{}, false, nerr
					}
					if !ok {
						continue
					}
					if hd.cur.CurTs == fastTs {
						fastHeads = append(fastHeads, hd)
					} else {
						jHeap.push(hd)
					}
				}
			}
		}

		if !skipRollups {
			for i := 0; i < k; i++ {
				if cur1m[i].count > 0 {
					rollup1mRows = append(rollup1mRows, cur1m[i])
					hrBkt := (cur1m[i].bucketNs / hrNs) * hrNs
					if cur1h[i].count > 0 && cur1h[i].bucketNs != hrBkt {
						rollup1hRows = append(rollup1hRows, cur1h[i])
						cur1h[i] = rollupAcc{signalID: ag.signals[i].SignalID, bucketNs: hrBkt}
					} else if cur1h[i].count == 0 {
						cur1h[i].bucketNs = hrBkt
					}
					cur1h[i].foldChild(cur1m[i])
				}
				if cur1h[i].count > 0 {
					rollup1hRows = append(rollup1hRows, cur1h[i])
				}
			}
		}

		for i, sig := range ag.signals {
			st := cursors[i].Stats()
			cursors[i].Close()
			dayStats.RawPoints += st.RawCount
			dayStats.DedupPoints += st.DedupCount
			dayStats.LWWConflicts += st.LWWConflicts
			dayStats.BlocksVerified += st.BlocksVerified
			dayStats.BlocksDeduped += st.BlocksDeduped
			ledgerBatch = append(ledgerBatch, struct {
				sig   *tsmscan.SignalEntry
				stats tsmscan.WindowStats
			}{sig: sig, stats: st})
		}
	}

	if err := commitAndCompressStream(); err != nil {
		return WideBucketMigrationStats{}, false, err
	}
	if err := waitPendingCompress(); err != nil {
		return WideBucketMigrationStats{}, false, err
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return WideBucketMigrationStats{}, false, fmt.Errorf("begin finalize tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	_, _ = tx.Exec(ctx, "SET LOCAL synchronous_commit = off")

	if len(exceptions) > 0 {
		if _, err := tx.Exec(ctx, `
			CREATE TEMP TABLE IF NOT EXISTS _tmp_val_exc (
				signal_id INTEGER NOT NULL,
				ts        TIMESTAMPTZ NOT NULL,
				ts_ns     SMALLINT NOT NULL,
				v_f64     DOUBLE PRECISION NOT NULL
			) ON COMMIT DELETE ROWS
		`); err != nil {
			return WideBucketMigrationStats{}, false, fmt.Errorf("create _tmp_val_exc: %w", err)
		}
		if _, err := tx.Exec(ctx, `TRUNCATE _tmp_val_exc`); err != nil {
			return WideBucketMigrationStats{}, false, fmt.Errorf("truncate _tmp_val_exc: %w", err)
		}
		epr, epw := io.Pipe()
		edone := make(chan error, 1)
		go func() {
			_, cerr := tx.Conn().PgConn().CopyFrom(ctx, epr, "COPY _tmp_val_exc (signal_id, ts, ts_ns, v_f64) FROM STDIN WITH (FORMAT binary)")
			_ = epr.CloseWithError(cerr)
			edone <- cerr
		}()
		ebc := NewBinaryCopyWriter(epw)
		for _, ex := range exceptions {
			ebc.BeginRow(4)
			ebc.WriteInt32(ex.signalID)
			ebc.WriteTimestamptz(ex.ts)
			ebc.WriteInt16(ex.tsNs)
			ebc.WriteFloat64(ex.val)
		}
		efin := ebc.Finish()
		_ = epw.CloseWithError(efin)
		ecopy := <-edone
		if efin != nil || ecopy != nil {
			return WideBucketMigrationStats{}, false, fmt.Errorf("binary COPY exceptions: %v / %v", efin, ecopy)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s (signal_id, ts, ts_ns, v_f64)
			SELECT signal_id, ts, ts_ns, v_f64 FROM _tmp_val_exc
			ON CONFLICT (signal_id, ts, ts_ns) DO UPDATE SET v_f64 = EXCLUDED.v_f64
		`, s.tbl("value_exceptions"))); err != nil {
			return WideBucketMigrationStats{}, false, fmt.Errorf("upsert value_exceptions: %w", err)
		}
	}

	if !skipRollups {
		if err := s.flushRollupsInTx(ctx, tx, "rollup_1m", rollup1mRows); err != nil {
			return WideBucketMigrationStats{}, false, err
		}
		if err := s.flushRollupsInTx(ctx, tx, "rollup_1h", rollup1hRows); err != nil {
			return WideBucketMigrationStats{}, false, err
		}
	}

	ledgerSQL := fmt.Sprintf(`
		INSERT INTO %s (
			bucket_name, day_start, signal_id,
			raw_count, dedup_count, lww_conflicts,
			min_ns, max_ns, sha256, chunk_name, sealed, completed_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, true, now())
		ON CONFLICT (bucket_name, day_start, signal_id) DO UPDATE
		  SET raw_count     = EXCLUDED.raw_count,
		      dedup_count   = EXCLUDED.dedup_count,
		      lww_conflicts = EXCLUDED.lww_conflicts,
		      min_ns        = EXCLUDED.min_ns,
		      max_ns        = EXCLUDED.max_ns,
		      sha256        = EXCLUDED.sha256,
		      chunk_name    = EXCLUDED.chunk_name,
		      sealed        = true,
		      completed_at  = now()
	`, s.tbl("migration_ledger"))

	lBatch := &pgx.Batch{}
	for _, item := range ledgerBatch {
		st := item.stats
		var minNsArg, maxNsArg, shaArg any
		if st.DedupCount > 0 {
			minNsArg = st.MinNs
			maxNsArg = st.MaxNs
			shaArg = st.SHA256
		}
		lBatch.Queue(
			ledgerSQL,
			plan.BucketName,
			dayStart,
			item.sig.SignalID,
			st.RawCount,
			st.DedupCount,
			st.LWWConflicts,
			minNsArg,
			maxNsArg,
			shaArg,
			plan.TableName,
		)
	}
	lbr := tx.SendBatch(ctx, lBatch)
	for range ledgerBatch {
		if _, err := lbr.Exec(); err != nil {
			_ = lbr.Close()
			return WideBucketMigrationStats{}, false, fmt.Errorf("seal migration_ledger: %w", err)
		}
	}
	if err := lbr.Close(); err != nil {
		return WideBucketMigrationStats{}, false, fmt.Errorf("close migration_ledger batch: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return WideBucketMigrationStats{}, false, fmt.Errorf("commit wide day tx: %w", err)
	}

	dayStats.Duration = time.Since(t0)
	return dayStats, false, nil
}
