package store

import (
	"context"
	"fmt"
	"io"
	"math"

	"github.com/jackc/pgx/v5"

	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

// rollupAcc accumulates 1m or 1h rollup metrics in-flight during streaming TSM decode.
type rollupAcc struct {
	bucketNs   int64
	signalID   int32
	count      int64
	numCount   int64
	minTsNs    int64
	maxTsNs    int64
	hasNum     bool
	sumVal     float64
	minVal     float64
	maxVal     float64
	firstVal   float64
	lastVal    float64
	trueCount  int64
	falseCount int64
}

func (r *rollupAcc) addCursor(cur *tsmscan.SignalCursor) {
	ts := cur.CurTs
	if r.count == 0 {
		r.minTsNs = ts
		r.maxTsNs = ts
	} else {
		if ts < r.minTsNs {
			r.minTsNs = ts
		}
		if ts > r.maxTsNs {
			r.maxTsNs = ts
		}
	}
	r.count++
	switch cur.CurType {
	case tsmscan.ValueTypeFloat:
		v := cur.CurF64
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			r.numCount++
			if !r.hasNum {
				r.hasNum = true
				r.firstVal = v
				r.lastVal = v
				r.minVal = v
				r.maxVal = v
				r.sumVal = v
			} else {
				r.sumVal += v
				if v < r.minVal {
					r.minVal = v
				}
				if v > r.maxVal {
					r.maxVal = v
				}
				r.lastVal = v
			}
		}
	case tsmscan.ValueTypeInt:
		v := float64(cur.CurI64)
		r.numCount++
		if !r.hasNum {
			r.hasNum = true
			r.firstVal = v
			r.lastVal = v
			r.minVal = v
			r.maxVal = v
			r.sumVal = v
		} else {
			r.sumVal += v
			if v < r.minVal {
				r.minVal = v
			}
			if v > r.maxVal {
				r.maxVal = v
			}
			r.lastVal = v
		}
	case tsmscan.ValueTypeBool:
		if cur.CurBool {
			r.trueCount++
		} else {
			r.falseCount++
		}
	}
}

func (r *rollupAcc) foldChild(c rollupAcc) {
	if c.count == 0 {
		return
	}
	if r.count == 0 {
		r.minTsNs = c.minTsNs
		r.maxTsNs = c.maxTsNs
	} else {
		if c.minTsNs < r.minTsNs {
			r.minTsNs = c.minTsNs
		}
		if c.maxTsNs > r.maxTsNs {
			r.maxTsNs = c.maxTsNs
		}
	}
	r.count += c.count
	r.numCount += c.numCount
	r.trueCount += c.trueCount
	r.falseCount += c.falseCount
	if c.hasNum {
		if !r.hasNum {
			r.hasNum = true
			r.firstVal = c.firstVal
			r.lastVal = c.lastVal
			r.minVal = c.minVal
			r.maxVal = c.maxVal
			r.sumVal = c.sumVal
		} else {
			r.sumVal += c.sumVal
			if c.minVal < r.minVal {
				r.minVal = c.minVal
			}
			if c.maxVal > r.maxVal {
				r.maxVal = c.maxVal
			}
			r.lastVal = c.lastVal
		}
	}
}

func (s *Store) flushRollupsInTx(ctx context.Context, tx pgx.Tx, targetTable string, rows []rollupAcc) error {
	if len(rows) == 0 {
		return nil
	}
	tmpName := "_tmp_" + targetTable
	createSQL := fmt.Sprintf(`
		CREATE TEMP TABLE IF NOT EXISTS %s (
			bucket       TIMESTAMPTZ NOT NULL,
			signal_id    INTEGER NOT NULL,
			sample_count BIGINT NOT NULL,
			min_ts       TIMESTAMPTZ,
			max_ts       TIMESTAMPTZ,
			avg_val      DOUBLE PRECISION,
			min_val      DOUBLE PRECISION,
			max_val      DOUBLE PRECISION,
			sum_val      DOUBLE PRECISION,
			first_val    DOUBLE PRECISION,
			last_val     DOUBLE PRECISION,
			true_count   BIGINT NOT NULL,
			false_count  BIGINT NOT NULL
		) ON COMMIT DELETE ROWS
	`, tmpName)
	if _, err := tx.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("create temp %s: %w", tmpName, err)
	}
	if _, err := tx.Exec(ctx, "TRUNCATE "+tmpName); err != nil {
		return fmt.Errorf("truncate temp %s: %w", tmpName, err)
	}

	pr, pw := io.Pipe()
	copySQL := fmt.Sprintf(
		"COPY %s (bucket, signal_id, sample_count, min_ts, max_ts, avg_val, min_val, max_val, sum_val, first_val, last_val, true_count, false_count) FROM STDIN WITH (FORMAT binary)",
		tmpName,
	)
	done := make(chan error, 1)
	go func() {
		_, err := tx.Conn().PgConn().CopyFrom(ctx, pr, copySQL)
		_ = pr.CloseWithError(err)
		done <- err
	}()

	bc := NewBinaryCopyWriter(pw)
	for _, r := range rows {
		bc.BeginRow(13)
		bc.WriteTimestamptzMicro(r.bucketNs / 1000)
		bc.WriteInt32(r.signalID)
		bc.WriteInt64(r.count)
		bc.WriteTimestamptzMicro(r.minTsNs / 1000)
		bc.WriteTimestamptzMicro(r.maxTsNs / 1000)
		if r.hasNum && r.numCount > 0 {
			bc.WriteFloat64(r.sumVal / float64(r.numCount))
			bc.WriteFloat64(r.minVal)
			bc.WriteFloat64(r.maxVal)
			bc.WriteFloat64(r.sumVal)
			bc.WriteFloat64(r.firstVal)
			bc.WriteFloat64(r.lastVal)
		} else {
			bc.WriteNull()
			bc.WriteNull()
			bc.WriteNull()
			bc.WriteNull()
			bc.WriteNull()
			bc.WriteNull()
		}
		bc.WriteInt64(r.trueCount)
		bc.WriteInt64(r.falseCount)
	}
	finErr := bc.Finish()
	_ = pw.CloseWithError(finErr)
	copyErr := <-done
	if finErr != nil {
		return fmt.Errorf("binary COPY %s finish: %w", tmpName, finErr)
	}
	if copyErr != nil {
		return fmt.Errorf("binary COPY %s: %w", tmpName, copyErr)
	}

	upsertSQL := fmt.Sprintf(`
		INSERT INTO %s (
			bucket, signal_id, sample_count, min_ts, max_ts,
			avg_val, min_val, max_val, sum_val, first_val, last_val,
			true_count, false_count
		)
		SELECT
			bucket, signal_id, sample_count, min_ts, max_ts,
			avg_val, min_val, max_val, sum_val, first_val, last_val,
			true_count, false_count
		FROM %s
		ON CONFLICT (signal_id, bucket) DO UPDATE
		  SET sample_count = EXCLUDED.sample_count,
		      min_ts       = EXCLUDED.min_ts,
		      max_ts       = EXCLUDED.max_ts,
		      avg_val      = EXCLUDED.avg_val,
		      min_val      = EXCLUDED.min_val,
		      max_val      = EXCLUDED.max_val,
		      sum_val      = EXCLUDED.sum_val,
		      first_val    = EXCLUDED.first_val,
		      last_val     = EXCLUDED.last_val,
		      true_count   = EXCLUDED.true_count,
		      false_count  = EXCLUDED.false_count
	`, s.tbl(targetTable), tmpName)
	if _, err := tx.Exec(ctx, upsertSQL); err != nil {
		return fmt.Errorf("upsert %s.%s: %w", s.Schema, targetTable, err)
	}
	return nil
}
