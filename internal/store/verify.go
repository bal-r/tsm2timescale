package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

// CompressAllWideChunks compresses any remaining uncompressed chunks across the given tables.
func (s *Store) CompressAllWideChunks(ctx context.Context, tableNames []string) (int, error) {
	compressed := 0
	for _, tbl := range tableNames {
		rows, err := s.Pool.Query(ctx, `
			SELECT format('%I.%I', chunk_schema, chunk_name)
			FROM timescaledb_information.chunks
			WHERE hypertable_schema = $1
			  AND hypertable_name = $2
			  AND NOT is_compressed
			ORDER BY range_start ASC
		`, s.Schema, tbl)
		if err != nil {
			return compressed, fmt.Errorf("list uncompressed chunks for %s.%s: %w", s.Schema, tbl, err)
		}
		var chunks []string
		for rows.Next() {
			var cname string
			if err := rows.Scan(&cname); err != nil {
				rows.Close()
				return compressed, err
			}
			chunks = append(chunks, cname)
		}
		rows.Close()

		for _, cname := range chunks {
			if _, err := s.Pool.Exec(ctx, `SELECT compress_chunk($1::regclass, if_not_compressed => true)`, cname); err != nil {
				return compressed, fmt.Errorf("compress_chunk(%s): %w", cname, err)
			}
			compressed++
		}
	}
	return compressed, nil
}

// ReconcileWideSignalMetadata updates signals (point_count, first_ts, last_ts, last_*)
// and measurements (row_count, first_ts, last_ts) from sealed migration_ledger + wide tables.
func (s *Store) ReconcileWideSignalMetadata(ctx context.Context, plans []*WideMeasurementPlan, sd *StringDict) error {
	sigTbl := s.tbl("signals")
	ledgerTbl := s.tbl("migration_ledger")
	excTbl := s.tbl("value_exceptions")
	measTbl := s.tbl("measurements")

	for _, plan := range plans {
		_, err := s.Pool.Exec(ctx, fmt.Sprintf(`
			WITH agg AS (
				SELECT
					l.signal_id,
					COALESCE(SUM(l.dedup_count), 0)::bigint AS total_pts,
					MIN(l.min_ns) AS min_ns,
					MAX(l.max_ns) AS max_ns
				FROM %s l
				JOIN %s s ON s.signal_id = l.signal_id
				WHERE s.measurement_id = $1 AND l.sealed = true AND l.dedup_count > 0
				GROUP BY l.signal_id
			)
			UPDATE %s s
			SET point_count = agg.total_pts,
			    first_ts    = (TIMESTAMPTZ '1970-01-01 00:00:00+00' + (agg.min_ns / 1000) * INTERVAL '1 microsecond'),
			    first_ts_ns = (agg.min_ns %% 1000)::smallint,
			    last_ts     = (TIMESTAMPTZ '1970-01-01 00:00:00+00' + (agg.max_ns / 1000) * INTERVAL '1 microsecond'),
			    last_ts_ns  = (agg.max_ns %% 1000)::smallint
			FROM agg
			WHERE s.signal_id = agg.signal_id
		`, ledgerTbl, sigTbl, sigTbl), plan.MeasurementID)
		if err != nil {
			return fmt.Errorf("reconcile ledger counts for %s: %w", plan.TableName, err)
		}

		wideRel := s.tbl(plan.TableName)
		for _, gp := range plan.Groups {
			for i, sig := range gp.Signals {
				var lastTs *time.Time
				var lastNs int16
				if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
					SELECT last_ts, last_ts_ns FROM %s WHERE signal_id = $1
				`, sigTbl), sig.SignalID).Scan(&lastTs, &lastNs); err != nil || lastTs == nil {
					continue
				}
				colSpec := plan.Columns[gp.ColIndex[i]]
				colIdent := pgx.Identifier{colSpec.ColumnName}.Sanitize()

				q := fmt.Sprintf(`
					SELECT t.%s, e.v_f64
					FROM %s t
					LEFT JOIN %s e
					  ON e.signal_id = $1 AND e.ts = t.ts AND e.ts_ns = t.ts_ns
					WHERE t.series_group_id = $2
					  AND t.ts = $3 AND t.ts_ns = $4
					LIMIT 1
				`, colIdent, wideRel, excTbl)

				var rawVal any
				var excF64 *float64
				if err := s.Pool.QueryRow(ctx, q, sig.SignalID, gp.SeriesGroupID, *lastTs, lastNs).Scan(&rawVal, &excF64); err != nil {
					continue
				}
				var lastF64 *float64
				var lastI64 *int64
				var lastBool *bool
				var lastText *string

				switch sig.Parsed.ValueType {
				case tsmscan.ValueTypeFloat:
					if excF64 != nil {
						lastF64 = excF64
					} else if rawVal != nil {
						switch v := rawVal.(type) {
						case int64:
							fv := float64(v) / tsmscan.Pow10Table[colSpec.ScalePow10]
							lastF64 = &fv
						case float32:
							fv := float64(v)
							lastF64 = &fv
						case float64:
							fv := v
							lastF64 = &fv
						}
					}
				case tsmscan.ValueTypeInt:
					if v, ok := rawVal.(int64); ok {
						lastI64 = &v
					}
				case tsmscan.ValueTypeBool:
					if v, ok := rawVal.(bool); ok {
						lastBool = &v
					}
				case tsmscan.ValueTypeText:
					if colSpec.IsDict {
						if code, ok := rawVal.(int16); ok {
							if lbl, found := sd.LabelFor(code); found {
								lastText = &lbl
							}
						}
					} else if v, ok := rawVal.(string); ok {
						lastText = &v
					}
				}

				_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`
					UPDATE %s
					SET last_f64 = $2, last_i64 = $3, last_bool = $4, last_text = $5
					WHERE signal_id = $1
				`, sigTbl), sig.SignalID, lastF64, lastI64, lastBool, lastText)
			}
		}

		var rowCount int64
		var minTs, maxTs *time.Time
		if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*)::bigint, MIN(ts), MAX(ts) FROM %s`, wideRel)).Scan(&rowCount, &minTs, &maxTs); err == nil {
			_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`
				UPDATE %s
				SET row_count = $2, first_ts = $3, last_ts = $4
				WHERE measurement_id = $1
			`, measTbl), plan.MeasurementID, rowCount, minTs, maxTs)
		}
	}
	return nil
}

// VerifyWindowDigestSQL recomputes the canonical SHA-256 of one (signal, UTC day) directly from
// the post-compression wide measurement hypertable (decoding ALP scale, exceptions, and string_dict).
func (s *Store) VerifyWindowDigestSQL(
	ctx context.Context,
	tableName string,
	colSpec WideColumnSpec,
	sig *tsmscan.SignalEntry,
	sd *StringDict,
	dayStart time.Time,
) (int64, string, error) {
	dayEnd := dayStart.Add(24 * time.Hour)
	colIdent := pgx.Identifier{colSpec.ColumnName}.Sanitize()
	wideRel := s.tbl(tableName)
	excTbl := s.tbl("value_exceptions")

	q := fmt.Sprintf(`
		SELECT t.ts, t.ts_ns, t.%s, e.v_f64
		FROM %s t
		LEFT JOIN %s e
		  ON e.signal_id = $1 AND e.ts = t.ts AND e.ts_ns = t.ts_ns
		WHERE t.series_group_id = $2
		  AND t.ts >= $3 AND t.ts < $4
		  AND (t.%s IS NOT NULL OR e.v_f64 IS NOT NULL)
		ORDER BY t.ts ASC, t.ts_ns ASC
	`, colIdent, wideRel, excTbl, colIdent)

	rows, err := s.Pool.Query(ctx, q, sig.SignalID, sig.SeriesGroupID, dayStart, dayEnd)
	if err != nil {
		return 0, "", fmt.Errorf("verify SQL query %s.%s: %w", tableName, colSpec.ColumnName, err)
	}
	defer rows.Close()

	acc := tsmscan.NewDigestAccumulator()
	var count int64
	for rows.Next() {
		var ts time.Time
		var tsNs int16
		var rawVal any
		var excF64 *float64
		if err := rows.Scan(&ts, &tsNs, &rawVal, &excF64); err != nil {
			return count, "", err
		}
		pt := tsmscan.SamplePoint{
			TsNs:  tsmscan.JoinUnixNano(ts, tsNs),
			Type:  sig.Parsed.ValueType,
			Valid: true,
		}
		switch sig.Parsed.ValueType {
		case tsmscan.ValueTypeFloat:
			if excF64 != nil {
				pt.F64 = *excF64
			} else {
				switch v := rawVal.(type) {
				case int64:
					pt.F64 = float64(v) / tsmscan.Pow10Table[colSpec.ScalePow10]
				case float32:
					pt.F64 = float64(v)
				case float64:
					pt.F64 = v
				}
			}
		case tsmscan.ValueTypeInt:
			if v, ok := rawVal.(int64); ok {
				pt.I64 = v
			}
		case tsmscan.ValueTypeBool:
			if v, ok := rawVal.(bool); ok {
				pt.Bool = v
			}
		case tsmscan.ValueTypeText:
			if colSpec.IsDict {
				if code, ok := rawVal.(int16); ok {
					lbl, okLbl := sd.LabelFor(code)
					if !okLbl {
						return count, "", fmt.Errorf("missing string_dict code %d", code)
					}
					pt.Text = lbl
				}
			} else if v, ok := rawVal.(string); ok {
				pt.Text = v
			}
		}
		acc.Add(pt)
		count++
	}
	if err := rows.Err(); err != nil {
		return count, "", err
	}
	if count == 0 {
		return 0, "", nil
	}
	return count, acc.SumHex(), nil
}
