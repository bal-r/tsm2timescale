package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/bal-r/tsm2timescale/internal/config"
	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

// ChunkPolicy controls how ProvisionWideCatalog selects TimescaleDB chunk intervals per measurement.
type ChunkPolicy struct {
	DefaultDuration time.Duration            // 0 = auto density-based sizing
	Overrides       map[string]time.Duration // Keys: "<bucket>/<measurement>" or "<measurement>"
}

// WideMeasurementPlan describes one wide measurement hypertable and its signal groups.
type WideMeasurementPlan struct {
	MeasurementID int32
	BucketID      int32
	BucketName    string
	Measurement   string
	TableName     string
	ChunkDuration time.Duration    // e.g. 1h for 1 kHz streams, 24h for standard, 30d for sparse
	Columns       []WideColumnSpec // Ordered physical columns (excluding ts, ts_ns, series_group_id)
	Groups        []WideGroupPlan  // Ordered by SeriesGroupID ASC
}

// WideColumnSpec defines one physical typed column on a wide measurement hypertable.
type WideColumnSpec struct {
	ColumnName  string
	StorageType string
	ScalePow10  int16
	IsDict      bool
}

// WideGroupPlan groups signals belonging to one SeriesGroupID inside a wide measurement table.
type WideGroupPlan struct {
	SeriesGroupID int32
	Signals       []*tsmscan.SignalEntry // Ordered to match Columns (or subset for multi-group tables)
	ColIndex      []int                  // Index into WideMeasurementPlan.Columns for each Signals[i]
}

// SanitizeIdent produces a valid PostgreSQL lowercase identifier matching ^[a-z][a-z0-9_]{0,maxLen-1}$.
func SanitizeIdent(raw string, prefix string, maxLen int) string {
	var b strings.Builder
	prevUnderscore := false
	for _, r := range strings.ToLower(raw) {
		isAlpha := r >= 'a' && r <= 'z'
		isDigit := r >= '0' && r <= '9'
		if isAlpha || isDigit {
			b.WriteRune(r)
			prevUnderscore = false
		} else if !prevUnderscore {
			b.WriteByte('_')
			prevUnderscore = true
		}
	}
	s := strings.Trim(b.String(), "_")
	if s == "" {
		s = "col"
	}
	if prefix != "" {
		s = prefix + s
	}
	if s[0] < 'a' || s[0] > 'z' {
		s = "c_" + s
	}
	if len(s) > maxLen {
		h := sha256.Sum256([]byte(raw))
		suffix := "_" + hex.EncodeToString(h[:3]) // 7 chars
		keep := maxLen - len(suffix)
		if keep < 4 {
			keep = 4
		}
		s = strings.TrimRight(s[:keep], "_") + suffix
	}
	return s
}

// MakeWideTableName constructs the canonical wide hypertable name for (bucket, measurement).
func MakeWideTableName(bucketName, measurement string) string {
	bSlug := SanitizeIdent(bucketName, "", 24)
	mSlug := SanitizeIdent(measurement, "", 32)
	full := "m_" + bSlug + "__" + mSlug
	if len(full) <= 63 {
		return full
	}
	h := sha256.Sum256([]byte(bucketName + "\x00" + measurement))
	suffix := "_" + hex.EncodeToString(h[:4]) // 9 chars
	return strings.TrimRight(full[:63-len(suffix)], "_") + suffix
}

// PostgresTypeForStorage maps tsmscan storage types to PostgreSQL column DDL types.
func PostgresTypeForStorage(storageType string) string {
	switch storageType {
	case tsmscan.StorageF64:
		return "DOUBLE PRECISION"
	case tsmscan.StorageF32:
		return "REAL"
	case tsmscan.StorageI64:
		return "BIGINT"
	case tsmscan.StorageI32:
		return "INTEGER"
	case tsmscan.StorageI16, tsmscan.StorageDictI16:
		return "SMALLINT"
	case tsmscan.StorageBool:
		return "BOOLEAN"
	default:
		return "TEXT"
	}
}

// SelectChunkDuration chooses a TimescaleDB chunk interval for (bucket, measurement) using explicit
// overrides, an explicit default, or automatic density estimation from the measurement's TSM footprint.
func SelectChunkDuration(bucketName, measurement string, sigs []*tsmscan.SignalEntry, policy ChunkPolicy) time.Duration {
	if policy.Overrides != nil {
		if d, ok := policy.Overrides[bucketName+"/"+measurement]; ok && d > 0 {
			return d
		}
		if d, ok := policy.Overrides[measurement]; ok && d > 0 {
			return d
		}
	}
	if policy.DefaultDuration > 0 {
		return policy.DefaultDuration
	}

	// Estimate distinct TSM bytes & active day span touched by this measurement's signals.
	seenFiles := make(map[int]*tsmscan.FileMeta)
	var minT, maxT int64
	hasBounds := false
	for _, sig := range sigs {
		for _, ref := range sig.Files {
			seenFiles[ref.File.ID] = ref.File
		}
		if !hasBounds {
			minT, maxT = sig.MinTime, sig.MaxTime
			hasBounds = true
		} else {
			if sig.MinTime < minT {
				minT = sig.MinTime
			}
			if sig.MaxTime > maxT {
				maxT = sig.MaxTime
			}
		}
	}

	var totalBytes int64
	for _, fm := range seenFiles {
		totalBytes += fm.SizeBytes
	}

	// Sparse measurements (< 16 MiB across all touched files) use 30-day chunks to avoid tiny-chunk sprawl.
	if totalBytes < 16*1024*1024 {
		return 30 * 24 * time.Hour
	}

	spanDays := float64(maxT-minT) / float64(24*time.Hour)
	if spanDays < 1 {
		spanDays = 1
	}
	bytesPerDay := float64(totalBytes) / spanDays

	// Very high-rate measurements (> 1.5 GiB raw TSM per day, e.g. kHz PLC streams) use 1-hour chunks
	// so uncompressed staging chunks stay bounded in RAM/NVMe before immediate compress_chunk().
	if bytesPerDay >= 1.5*1024*1024*1024 && len(sigs) >= 50 {
		return time.Hour
	}
	return 24 * time.Hour
}

// StringDict provides thread-safe mapping between repetitive text labels and 2-byte SMALLINT codes.
type StringDict struct {
	mu      sync.RWMutex
	byLabel map[string]int16
	byCode  map[int16]string
	next    int16
	store   *Store
}

// LoadStringDict loads all existing codes from <schema>.string_dict.
func (s *Store) LoadStringDict(ctx context.Context) (*StringDict, error) {
	sd := &StringDict{
		byLabel: make(map[string]int16, 32),
		byCode:  make(map[int16]string, 32),
		store:   s,
	}
	rows, err := s.Pool.Query(ctx, fmt.Sprintf(`SELECT code, label FROM %s ORDER BY code ASC`, s.tbl("string_dict")))
	if err != nil {
		return nil, fmt.Errorf("load string_dict: %w", err)
	}
	defer rows.Close()
	var maxCode int16 = -1
	for rows.Next() {
		var code int16
		var label string
		if err := rows.Scan(&code, &label); err != nil {
			return nil, err
		}
		sd.byLabel[label] = code
		sd.byCode[code] = label
		if code > maxCode {
			maxCode = code
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sd.next = maxCode + 1
	return sd, nil
}

// CodeFor returns the SMALLINT dictionary code for label, inserting it idempotently if new.
func (sd *StringDict) CodeFor(ctx context.Context, label string) (int16, error) {
	sd.mu.RLock()
	if code, ok := sd.byLabel[label]; ok {
		sd.mu.RUnlock()
		return code, nil
	}
	sd.mu.RUnlock()

	sd.mu.Lock()
	defer sd.mu.Unlock()
	if code, ok := sd.byLabel[label]; ok {
		return code, nil
	}

	tbl := sd.store.tbl("string_dict")
	var existing int16
	err := sd.store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT code FROM %s WHERE label = $1`, tbl), label).Scan(&existing)
	if err == nil {
		sd.byLabel[label] = existing
		sd.byCode[existing] = label
		if existing >= sd.next {
			sd.next = existing + 1
		}
		return existing, nil
	}

	code := sd.next
	sd.next++
	_, err = sd.store.Pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (code, label)
		VALUES ($1, $2)
		ON CONFLICT (label) DO NOTHING
	`, tbl), code, label)
	if err != nil {
		return 0, fmt.Errorf("insert string_dict %q: %w", label, err)
	}
	if err := sd.store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT code FROM %s WHERE label = $1`, tbl), label).Scan(&existing); err != nil {
		return 0, fmt.Errorf("fetch string_dict %q: %w", label, err)
	}
	sd.byLabel[label] = existing
	sd.byCode[existing] = label
	if existing >= sd.next {
		sd.next = existing + 1
	}
	return existing, nil
}

// LabelFor resolves a SMALLINT dictionary code back to its exact original label string.
func (sd *StringDict) LabelFor(code int16) (string, bool) {
	sd.mu.RLock()
	defer sd.mu.RUnlock()
	lbl, ok := sd.byCode[code]
	return lbl, ok
}

// ProvisionWideCatalog creates/updates buckets, measurements, all wide hypertables (<schema>.m_*),
// all typed physical columns, and all signal catalog mappings.
func (s *Store) ProvisionWideCatalog(
	ctx context.Context,
	orgName string,
	cat *tsmscan.BucketCatalog,
	chunkPolicy ChunkPolicy,
) (int32, []*WideMeasurementPlan, error) {
	var bucketID int32
	err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
		INSERT INTO %s (source_bucket_id, name, org_name, description)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE
		  SET source_bucket_id = EXCLUDED.source_bucket_id,
		      org_name         = EXCLUDED.org_name,
		      description      = COALESCE(NULLIF(EXCLUDED.description, ''), %s.description)
		RETURNING id
	`, s.tbl("buckets"), s.tbl("buckets")), cat.SourceBucketID, cat.BucketName, orgName, cat.Description).Scan(&bucketID)
	if err != nil {
		return 0, nil, fmt.Errorf("upsert bucket %q: %w", cat.BucketName, err)
	}

	byMeas := make(map[string][]*tsmscan.SignalEntry)
	for _, sig := range cat.Signals {
		byMeas[sig.Parsed.Measurement] = append(byMeas[sig.Parsed.Measurement], sig)
	}
	var measNames []string
	for m := range byMeas {
		measNames = append(measNames, m)
	}
	sort.Strings(measNames)

	plans := make([]*WideMeasurementPlan, 0, len(measNames))

	for _, meas := range measNames {
		sigs := byMeas[meas]
		tableName := MakeWideTableName(cat.BucketName, meas)
		chunkDuration := SelectChunkDuration(cat.BucketName, meas, sigs, chunkPolicy)
		chunkInterval := config.FormatPGInterval(chunkDuration)

		var measID int32
		err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT %s($1, $2, $3, $4::interval)
		`, s.tbl("ensure_measurement_table")), bucketID, meas, tableName, chunkInterval).Scan(&measID)
		if err != nil {
			return 0, nil, fmt.Errorf("ensure wide table %s.%s (%s): %w", cat.BucketName, meas, tableName, err)
		}

		// Detect multi-entity shared-schema measurements (multiple tagsets sharing field names)
		// vs single-machine wide measurements (all signals pivoted into one row per timestamp).
		tagGroups := make(map[string][]*tsmscan.SignalEntry)
		for _, sig := range sigs {
			tj := string(sig.Parsed.TagsJSON)
			tagGroups[tj] = append(tagGroups[tj], sig)
		}
		avgFieldsPerTag := float64(len(sigs)) / float64(len(tagGroups))
		multiEntity := len(tagGroups) > 1 && (len(sigs) > 900 || avgFieldsPerTag >= 3.0)

		plan := &WideMeasurementPlan{
			MeasurementID: measID,
			BucketID:      bucketID,
			BucketName:    cat.BucketName,
			Measurement:   meas,
			TableName:     tableName,
			ChunkDuration: chunkDuration,
		}

		reservedCols := map[string]bool{
			"ts":              true,
			"ts_ns":           true,
			"series_group_id": true,
		}

		if multiEntity {
			var tagKeys []string
			for tk := range tagGroups {
				tagKeys = append(tagKeys, tk)
			}
			sort.Strings(tagKeys)

			type colKey struct {
				field string
				vt    string
			}
			colKeyProfile := make(map[colKey]tsmscan.SignalProfile)
			var colKeys []colKey
			for _, sig := range sigs {
				ck := colKey{field: sig.Parsed.FieldName, vt: sig.Parsed.ValueType}
				prev, exists := colKeyProfile[ck]
				if !exists {
					colKeyProfile[ck] = sig.Profile
					colKeys = append(colKeys, ck)
				} else {
					colKeyProfile[ck] = widenProfile(prev, sig.Profile)
				}
			}
			sort.Slice(colKeys, func(i, j int) bool {
				if colKeys[i].field != colKeys[j].field {
					return colKeys[i].field < colKeys[j].field
				}
				return colKeys[i].vt < colKeys[j].vt
			})

			colIdxByKey := make(map[colKey]int, len(colKeys))
			usedNames := make(map[string]bool)
			for k, v := range reservedCols {
				usedNames[k] = v
			}
			for _, ck := range colKeys {
				prof := colKeyProfile[ck]
				base := SanitizeIdent(ck.field, "", 54)
				if prof.IsDict {
					base = SanitizeIdent("d_"+ck.field, "", 54)
				}
				colName := uniqueColName(base, usedNames)
				colIdxByKey[ck] = len(plan.Columns)
				plan.Columns = append(plan.Columns, WideColumnSpec{
					ColumnName:  colName,
					StorageType: prof.StorageType,
					ScalePow10:  prof.ScalePow10,
					IsDict:      prof.IsDict,
				})
			}

			for gIdx, tk := range tagKeys {
				gSigs := tagGroups[tk]
				sort.Slice(gSigs, func(i, j int) bool {
					return string(gSigs[i].Parsed.CompositeKey) < string(gSigs[j].Parsed.CompositeKey)
				})
				gp := WideGroupPlan{
					SeriesGroupID: int32(gIdx),
					Signals:       make([]*tsmscan.SignalEntry, len(gSigs)),
					ColIndex:      make([]int, len(gSigs)),
				}
				for i, sig := range gSigs {
					ck := colKey{field: sig.Parsed.FieldName, vt: sig.Parsed.ValueType}
					ci := colIdxByKey[ck]
					spec := plan.Columns[ci]
					sig.MeasurementID = measID
					sig.SeriesGroupID = int32(gIdx)
					sig.ColumnName = spec.ColumnName
					sig.Profile.StorageType = spec.StorageType
					sig.Profile.ScalePow10 = spec.ScalePow10
					sig.Profile.IsDict = spec.IsDict
					gp.Signals[i] = sig
					gp.ColIndex[i] = ci
				}
				plan.Groups = append(plan.Groups, gp)
			}
		} else {
			usedNames := make(map[string]bool)
			for k, v := range reservedCols {
				usedNames[k] = v
			}
			sort.Slice(sigs, func(i, j int) bool {
				return string(sigs[i].Parsed.CompositeKey) < string(sigs[j].Parsed.CompositeKey)
			})
			gp := WideGroupPlan{
				SeriesGroupID: 0,
				Signals:       make([]*tsmscan.SignalEntry, len(sigs)),
				ColIndex:      make([]int, len(sigs)),
			}
			for i, sig := range sigs {
				base := sig.Parsed.FieldName
				if sig.Profile.IsDict {
					if nodeID, ok := sig.Parsed.Tags["id"]; ok && nodeID != "" {
						base = "d_" + nodeID
					} else {
						base = "d_" + base
					}
				}
				colName := uniqueColName(SanitizeIdent(base, "", 54), usedNames)
				ci := len(plan.Columns)
				plan.Columns = append(plan.Columns, WideColumnSpec{
					ColumnName:  colName,
					StorageType: sig.Profile.StorageType,
					ScalePow10:  sig.Profile.ScalePow10,
					IsDict:      sig.Profile.IsDict,
				})
				sig.MeasurementID = measID
				sig.SeriesGroupID = 0
				sig.ColumnName = colName
				gp.Signals[i] = sig
				gp.ColIndex[i] = ci
			}
			plan.Groups = append(plan.Groups, gp)
		}

		if err := s.ensureWideColumns(ctx, tableName, plan.Columns); err != nil {
			return 0, nil, err
		}
		if err := s.upsertWideSignals(ctx, bucketID, sigs); err != nil {
			return 0, nil, err
		}
		plans = append(plans, plan)
	}

	return bucketID, plans, nil
}

func uniqueColName(base string, used map[string]bool) string {
	if !used[base] {
		used[base] = true
		return base
	}
	for n := 2; ; n++ {
		suffix := fmt.Sprintf("_%d", n)
		cand := base
		if len(cand)+len(suffix) > 63 {
			cand = strings.TrimRight(cand[:63-len(suffix)], "_")
		}
		cand += suffix
		if !used[cand] {
			used[cand] = true
			return cand
		}
	}
}

func widenProfile(a, b tsmscan.SignalProfile) tsmscan.SignalProfile {
	if a.StorageType == b.StorageType && a.ScalePow10 == b.ScalePow10 {
		return a
	}
	if a.StorageType == tsmscan.StorageI64 && b.StorageType == tsmscan.StorageI64 {
		sc := a.ScalePow10
		if b.ScalePow10 > sc {
			sc = b.ScalePow10
		}
		return tsmscan.SignalProfile{StorageType: tsmscan.StorageI64, ScalePow10: sc}
	}
	if a.IsDict && b.IsDict {
		return a
	}
	return tsmscan.SignalProfile{StorageType: tsmscan.StorageF64, ScalePow10: 0}
}

func (s *Store) ensureWideColumns(ctx context.Context, tableName string, cols []WideColumnSpec) error {
	if len(cols) == 0 {
		return nil
	}
	existing := make(map[string]bool)
	rows, err := s.Pool.Query(ctx, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2
	`, s.Schema, tableName)
	if err != nil {
		return fmt.Errorf("inspect columns for %s.%s: %w", s.Schema, tableName, err)
	}
	for rows.Next() {
		var cn string
		if err := rows.Scan(&cn); err != nil {
			rows.Close()
			return err
		}
		existing[cn] = true
	}
	rows.Close()

	var addClauses []string
	for _, c := range cols {
		if existing[c.ColumnName] {
			continue
		}
		pgType := PostgresTypeForStorage(c.StorageType)
		addClauses = append(addClauses, fmt.Sprintf("ADD COLUMN IF NOT EXISTS %s %s", pgx.Identifier{c.ColumnName}.Sanitize(), pgType))
	}
	if len(addClauses) == 0 {
		return nil
	}

	const ddlBatch = 100
	for start := 0; start < len(addClauses); start += ddlBatch {
		end := start + ddlBatch
		if end > len(addClauses) {
			end = len(addClauses)
		}
		stmt := fmt.Sprintf("ALTER TABLE %s %s", s.tbl(tableName), strings.Join(addClauses[start:end], ", "))
		if _, err := s.Pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("alter wide table %s.%s: %w", s.Schema, tableName, err)
		}
	}
	return nil
}

func (s *Store) upsertWideSignals(ctx context.Context, bucketID int32, sigs []*tsmscan.SignalEntry) error {
	const batchSize = 250
	upsertSQL := fmt.Sprintf(`
		INSERT INTO %s (
			bucket_id, measurement_id, series_group_id, series_key,
			measurement, tags, field_name, value_type,
			column_name, storage_type, scale_pow10, is_dict
		) VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (bucket_id, series_key, value_type) DO UPDATE
		  SET measurement_id  = EXCLUDED.measurement_id,
		      series_group_id = EXCLUDED.series_group_id,
		      measurement     = EXCLUDED.measurement,
		      tags            = EXCLUDED.tags,
		      field_name      = EXCLUDED.field_name,
		      column_name     = EXCLUDED.column_name,
		      storage_type    = EXCLUDED.storage_type,
		      scale_pow10     = EXCLUDED.scale_pow10,
		      is_dict         = EXCLUDED.is_dict
		RETURNING signal_id
	`, s.tbl("signals"))

	for start := 0; start < len(sigs); start += batchSize {
		end := start + batchSize
		if end > len(sigs) {
			end = len(sigs)
		}
		batch := &pgx.Batch{}
		for _, sig := range sigs[start:end] {
			batch.Queue(
				upsertSQL,
				bucketID,
				sig.MeasurementID,
				sig.SeriesGroupID,
				sig.Parsed.CompositeKey,
				sig.Parsed.Measurement,
				string(sig.Parsed.TagsJSON),
				sig.Parsed.FieldName,
				sig.Parsed.ValueType,
				sig.ColumnName,
				sig.Profile.StorageType,
				sig.Profile.ScalePow10,
				sig.Profile.IsDict,
			)
		}
		br := s.Pool.SendBatch(ctx, batch)
		for _, sig := range sigs[start:end] {
			if err := br.QueryRow().Scan(&sig.SignalID); err != nil {
				_ = br.Close()
				return fmt.Errorf("upsert wide signal %q: %w", string(sig.Parsed.CompositeKey), err)
			}
		}
		if err := br.Close(); err != nil {
			return fmt.Errorf("close wide signal upsert batch: %w", err)
		}
	}
	return nil
}
