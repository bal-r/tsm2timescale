package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bal-r/tsm2timescale/internal/config"
	"github.com/bal-r/tsm2timescale/internal/diskguard"
	"github.com/bal-r/tsm2timescale/internal/store"
	"github.com/bal-r/tsm2timescale/internal/tsmscan"
)

var (
	version = "dev"
	commit  = "none"
)

type commonFlags struct {
	engineDir       string
	dbURL           string
	schema          string
	orgName         string
	retentionPolicy string
	bucketsSpec     string
	excludeBuckets  string
	shardsSpec      string
	chunkInterval   string
	chunkOverrides  string
	dictFields      string
	autoDictMaxCard int
	diskGuardPath   string
	minFreeGiB      float64
	workers         int
	minYear         int
	maxYear         int
	skipRollups     bool
	verifyWindows   int
	jsonOut         string
}

func parseCommonFlags(cmd string, args []string) commonFlags {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	var cf commonFlags
	fs.StringVar(&cf.engineDir, "engine-dir", config.EnvOr("INFLUX_ENGINE_DIR", ""), "Path to read-only InfluxDB v2 engine directory (containing data/ and wal/)")
	fs.StringVar(&cf.dbURL, "db-url", config.EnvOr("TIMESCALE_URL", ""), "PostgreSQL/TimescaleDB DSN (TCP or Unix socket)")
	fs.StringVar(&cf.schema, "schema", config.EnvOr("TIMESCALE_SCHEMA", "historian"), "Target PostgreSQL schema (auto-bootstrapped if missing)")
	fs.StringVar(&cf.orgName, "org", config.EnvOr("INFLUX_ORG_NAME", "default"), "Logical organization label stored in buckets metadata")
	fs.StringVar(&cf.retentionPolicy, "retention-policy", config.EnvOr("INFLUX_RETENTION_POLICY", "autogen"), "InfluxDB retention policy subdirectory under data/<bucket_id>/")
	fs.StringVar(&cf.bucketsSpec, "buckets", config.EnvOr("TARGET_BUCKETS", ""), "Optional comma-separated <bucket_id>=<name> targets (default: auto-discover all non-system buckets)")
	fs.StringVar(&cf.excludeBuckets, "exclude-buckets", config.EnvOr("EXCLUDE_BUCKETS", ""), "Comma-separated bucket IDs to skip during auto-discovery")
	fs.StringVar(&cf.shardsSpec, "shards", "", "Optional comma-separated shard IDs to scope pilot runs")
	fs.StringVar(&cf.chunkInterval, "chunk-interval", "auto", "TimescaleDB chunk interval ('auto', '1h', '6h', '1d', '7d', '30d')")
	fs.StringVar(&cf.chunkOverrides, "chunk-overrides", "", "Optional per-measurement chunk overrides (e.g. 'press_1khz=1h,events=30d')")
	fs.StringVar(&cf.dictFields, "dict-fields", "Quality", "Comma-separated field names forced into SMALLINT string dictionary encoding")
	fs.IntVar(&cf.autoDictMaxCard, "auto-dict-max-cardinality", 32, "Auto-promote repetitive text columns with <= N distinct sampled values to dict_i16 (0 disables)")
	fs.StringVar(&cf.diskGuardPath, "disk-guard-path", config.EnvOr("DISK_GUARD_PATH", ""), "Optional filesystem path guarded against filling disk (empty disables)")
	fs.Float64Var(&cf.minFreeGiB, "min-free-gb", 20.0, "Minimum free GiB required on --disk-guard-path before each work unit")
	fs.IntVar(&cf.workers, "workers", 6, "Number of parallel (measurement, day) workers")
	fs.IntVar(&cf.minYear, "min-year", 2020, "Minimum valid UTC year (earlier timestamps are quarantined)")
	fs.IntVar(&cf.maxYear, "max-year", 2035, "Maximum valid UTC year exclusive")
	fs.BoolVar(&cf.skipRollups, "skip-rollups", false, "Skip in-flight 1m/1h rollup table writes")
	fs.IntVar(&cf.verifyWindows, "verify-windows", 25, "Number of (signal, day) windows per bucket to SHA-256 verify post-compression")
	fs.StringVar(&cf.jsonOut, "json-out", "", "Optional file path to write JSON report")
	_ = fs.Parse(args)
	return cf
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `tsm2timescale — read-only InfluxDB v2 TSM to TimescaleDB wide+ALP migrator

Usage:
  tsm2timescale <command> [flags]

Commands:
  init      Bootstrap the target TimescaleDB schema without reading TSM files
  scan      Read-only discovery, WAL check, and ALP/type profiling of TSM buckets
  migrate   Stream TSM buckets into wide+ALP TimescaleDB hypertables + rollups
  verify    Re-hash compressed TimescaleDB windows against fresh TSM reads
  version   Print binary version

Run 'tsm2timescale <command> -h' for flags.
`)
}

func resolveTargets(cf commonFlags) ([]config.BucketTarget, error) {
	if strings.TrimSpace(cf.engineDir) == "" {
		return nil, fmt.Errorf("--engine-dir or INFLUX_ENGINE_DIR is required")
	}
	targets, err := config.ParseBucketTargets(cf.bucketsSpec, cf.retentionPolicy)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		exclude := config.ParseStringSet(cf.excludeBuckets)
		targets, err = config.DiscoverBucketTargets(cf.engineDir, cf.retentionPolicy, exclude)
		if err != nil {
			return nil, err
		}
	}
	return targets, nil
}

func buildProfileOptions(cf commonFlags) tsmscan.ProfileOptions {
	opts := tsmscan.DefaultProfileOptions(cf.workers)
	opts.AutoDictMaxCard = cf.autoDictMaxCard
	opts.DictFields = make(map[string]bool)
	for _, f := range strings.Split(cf.dictFields, ",") {
		f = strings.TrimSpace(strings.ToLower(f))
		if f != "" {
			opts.DictFields[f] = true
		}
	}
	return opts
}

func buildChunkPolicy(cf commonFlags) (store.ChunkPolicy, error) {
	defDur, err := config.ParseChunkDuration(cf.chunkInterval)
	if err != nil {
		return store.ChunkPolicy{}, err
	}
	overrides, err := config.ParseChunkOverrides(cf.chunkOverrides)
	if err != nil {
		return store.ChunkPolicy{}, err
	}
	return store.ChunkPolicy{
		DefaultDuration: defDur,
		Overrides:       overrides,
	}, nil
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}
	sub := strings.ToLower(strings.TrimSpace(os.Args[1]))
	switch sub {
	case "-h", "--help", "help":
		printUsage()
		return
	case "version", "--version", "-v":
		fmt.Printf("tsm2timescale %s (%s)\n", version, commit)
		return
	}

	cf := parseCommonFlags(sub, os.Args[2:])
	ctx := context.Background()

	switch sub {
	case "init":
		if err := runInit(ctx, cf); err != nil {
			log.Fatalf("ERROR [init]: %v", err)
		}
	case "scan":
		if err := runScan(cf); err != nil {
			log.Fatalf("ERROR [scan]: %v", err)
		}
	case "migrate":
		if err := runMigrate(ctx, cf); err != nil {
			log.Fatalf("ERROR [migrate]: %v", err)
		}
	case "verify":
		if err := runVerify(ctx, cf); err != nil {
			log.Fatalf("ERROR [verify]: %v", err)
		}
	default:
		fmt.Fprintf(os.Stderr, "Unknown subcommand %q\n\n", sub)
		printUsage()
		os.Exit(2)
	}
}

func runInit(ctx context.Context, cf commonFlags) error {
	if cf.dbURL == "" {
		return fmt.Errorf("--db-url or TIMESCALE_URL is required")
	}
	st, err := store.Connect(ctx, cf.dbURL, cf.schema, 4)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.EnsureSchema(ctx); err != nil {
		return err
	}
	log.Printf("Schema %q initialized successfully.", st.Schema)
	return nil
}

func collectActiveUTCDays(cat *tsmscan.BucketCatalog, minValidNs, maxValidNs int64) []int64 {
	const dayNs = int64(24 * time.Hour)
	daySet := make(map[int64]bool)
	for _, sig := range cat.Signals {
		for _, ref := range sig.Files {
			lo := ref.MinTime
			hi := ref.MaxTime
			if hi < minValidNs || lo >= maxValidNs {
				continue
			}
			if lo < minValidNs {
				lo = minValidNs
			}
			if hi >= maxValidNs {
				hi = maxValidNs - 1
			}
			startDay := tsmscan.FloorUTCDay(lo)
			endDay := tsmscan.FloorUTCDay(hi)
			for d := startDay; d <= endDay; d += dayNs {
				daySet[d] = true
			}
		}
	}
	days := make([]int64, 0, len(daySet))
	for d := range daySet {
		days = append(days, d)
	}
	sort.Slice(days, func(i, j int) bool { return days[i] < days[j] })
	return days
}

func collectQuarantined(cat *tsmscan.BucketCatalog, minValidNs, maxValidNs int64) ([]store.QuarantinedRecord, error) {
	pool := tsmscan.NewReaderPool(128)
	defer func() { _ = pool.Close() }()

	var out []store.QuarantinedRecord
	for _, sig := range cat.Signals {
		if sig.MinTime < minValidNs {
			_, err := tsmscan.MergeSignalWindow(pool, sig, math.MinInt64, minValidNs-1, tsmscan.ModeStream, false, func(pt tsmscan.SamplePoint) error {
				out = append(out, store.QuarantinedRecord{
					BucketName:  cat.BucketName,
					Measurement: sig.Parsed.Measurement,
					TagsJSON:    sig.Parsed.TagsJSON,
					FieldName:   sig.Parsed.FieldName,
					RawNs:       pt.TsNs,
					ValueType:   pt.Type,
					ValueText:   pt.FormatValueText(),
					Reason:      "timestamp_before_lower_bound",
				})
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
		if sig.MaxTime >= maxValidNs {
			_, err := tsmscan.MergeSignalWindow(pool, sig, maxValidNs, math.MaxInt64, tsmscan.ModeStream, false, func(pt tsmscan.SamplePoint) error {
				out = append(out, store.QuarantinedRecord{
					BucketName:  cat.BucketName,
					Measurement: sig.Parsed.Measurement,
					TagsJSON:    sig.Parsed.TagsJSON,
					FieldName:   sig.Parsed.FieldName,
					RawNs:       pt.TsNs,
					ValueType:   pt.Type,
					ValueText:   pt.FormatValueText(),
					Reason:      "timestamp_after_upper_bound",
				})
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func runScan(cf commonFlags) error {
	targets, err := resolveTargets(cf)
	if err != nil {
		return err
	}
	shardFilter := config.ParseShardFilter(cf.shardsSpec)
	minValidNs, maxValidNs := config.ValidBoundsNs(cf.minYear, cf.maxYear)
	profOpts := buildProfileOptions(cf)

	if cf.diskGuardPath != "" {
		freeGiB, err := diskguard.Check(cf.diskGuardPath, cf.minFreeGiB)
		if err != nil {
			return err
		}
		log.Printf("Disk guard OK: %s has %.2f GiB free (floor=%.2f GiB)", cf.diskGuardPath, freeGiB, cf.minFreeGiB)
	}

	type bucketScanOut struct {
		BucketName     string         `json:"bucket_name"`
		SourceBucketID string         `json:"source_bucket_id"`
		Shards         int            `json:"shards"`
		TSMFiles       int            `json:"tsm_files"`
		RawTSMGiB      float64        `json:"raw_tsm_gib"`
		Signals        int            `json:"signals"`
		ActiveDays     int            `json:"active_days"`
		ProfileCounts  map[string]int `json:"profile_counts"`
	}
	var report []bucketScanOut

	for _, t := range targets {
		cat, err := tsmscan.DiscoverBucket(cf.engineDir, t.SourceID, t.Name, t.RetentionPolicy, t.Description, shardFilter)
		if err != nil {
			return err
		}
		if err := tsmscan.ProfileBucketSignals(cat, profOpts); err != nil {
			return err
		}
		days := collectActiveUTCDays(cat, minValidNs, maxValidNs)
		profCounts := map[string]int{}
		for _, sig := range cat.Signals {
			key := sig.Profile.StorageType
			if sig.Profile.ScalePow10 > 0 {
				key = fmt.Sprintf("%s_alp1e%d", key, sig.Profile.ScalePow10)
			}
			profCounts[key]++
		}
		log.Printf(
			"Bucket %s (%s): shards=%d files=%d raw=%.2f GiB signals=%d active_days=%d profiles=%v",
			cat.BucketName, cat.SourceBucketID, len(cat.Shards), len(cat.Files),
			float64(cat.TotalTSMBytes)/(1024*1024*1024), len(cat.Signals), len(days), profCounts,
		)
		report = append(report, bucketScanOut{
			BucketName:     cat.BucketName,
			SourceBucketID: cat.SourceBucketID,
			Shards:         len(cat.Shards),
			TSMFiles:       len(cat.Files),
			RawTSMGiB:      float64(cat.TotalTSMBytes) / (1024 * 1024 * 1024),
			Signals:        len(cat.Signals),
			ActiveDays:     len(days),
			ProfileCounts:  profCounts,
		})
	}
	if cf.jsonOut != "" {
		b, _ := json.MarshalIndent(report, "", "  ")
		return os.WriteFile(cf.jsonOut, b, 0o644)
	}
	return nil
}

func runMigrate(ctx context.Context, cf commonFlags) error {
	if cf.dbURL == "" {
		return fmt.Errorf("--db-url or TIMESCALE_URL is required")
	}
	targets, err := resolveTargets(cf)
	if err != nil {
		return err
	}
	chunkPolicy, err := buildChunkPolicy(cf)
	if err != nil {
		return err
	}
	shardFilter := config.ParseShardFilter(cf.shardsSpec)
	minValidNs, maxValidNs := config.ValidBoundsNs(cf.minYear, cf.maxYear)
	profOpts := buildProfileOptions(cf)

	freeBefore, err := diskguard.Check(cf.diskGuardPath, cf.minFreeGiB)
	if err != nil {
		return err
	}
	if cf.diskGuardPath != "" {
		log.Printf("Pre-migration disk guard OK: %s has %.2f GiB free (safety floor=%.2f GiB)", cf.diskGuardPath, freeBefore, cf.minFreeGiB)
	}

	st, err := store.Connect(ctx, cf.dbURL, cf.schema, int32(cf.workers*2+6))
	if err != nil {
		return err
	}
	defer st.Close()

	if err := st.EnsureSchema(ctx); err != nil {
		return err
	}

	sd, err := st.LoadStringDict(ctx)
	if err != nil {
		return err
	}

	tStart := time.Now()
	var grandPts, grandWideRows, grandExc int64

	for _, t := range targets {
		log.Printf("=== Discovering & profiling bucket %s (%s) ===", t.Name, t.SourceID)
		cat, err := tsmscan.DiscoverBucket(cf.engineDir, t.SourceID, t.Name, t.RetentionPolicy, t.Description, shardFilter)
		if err != nil {
			return err
		}
		if err := tsmscan.ProfileBucketSignals(cat, profOpts); err != nil {
			return err
		}

		profSummary := map[string]int{}
		for _, sig := range cat.Signals {
			k := sig.Profile.StorageType
			if sig.Profile.ScalePow10 > 0 {
				k = fmt.Sprintf("%s_alp1e%d", k, sig.Profile.ScalePow10)
			}
			profSummary[k]++
		}
		log.Printf("Bucket %s profiled (%d signals across %d shards, %d TSM files): %v",
			cat.BucketName, len(cat.Signals), len(cat.Shards), len(cat.Files), profSummary)

		_, plans, err := st.ProvisionWideCatalog(ctx, cf.orgName, cat, chunkPolicy)
		if err != nil {
			return err
		}
		for _, p := range plans {
			log.Printf("  Wide table %s.%s: %d physical cols, %d series groups, chunk=%s",
				st.Schema, p.TableName, len(p.Columns), len(p.Groups), config.FormatPGInterval(p.ChunkDuration))
		}

		qRecs, err := collectQuarantined(cat, minValidNs, maxValidNs)
		if err != nil {
			return fmt.Errorf("collect quarantined %s: %w", cat.BucketName, err)
		}
		if len(qRecs) > 0 {
			ins, err := st.InsertQuarantined(ctx, qRecs)
			if err != nil {
				return err
			}
			log.Printf("  Quarantined %d outlier(s) (%d newly inserted)", len(qRecs), ins)
		}

		activeDays := collectActiveUTCDays(cat, minValidNs, maxValidNs)
		log.Printf("  Streaming %d active UTC days across %d wide tables with %d parallel workers...",
			len(activeDays), len(plans), cf.workers)

		bStats, err := st.MigrateBucketWide(ctx, plans, sd, activeDays, cf.workers, cf.diskGuardPath, cf.minFreeGiB, cf.skipRollups)
		if err != nil {
			return err
		}

		grandPts += bStats.DedupPoints
		grandWideRows += bStats.WideRows
		grandExc += bStats.ALPExceptions

		rateM := 0.0
		if bStats.Duration.Seconds() > 0 {
			rateM = float64(bStats.DedupPoints) / bStats.Duration.Seconds() / 1e6
		}
		log.Printf(
			"=== Bucket %s COMPLETE in %.1fs: dedup_pts=%d wide_rows=%d (%.1fx collapse) alp_exc=%d rate=%.2fM pts/s ===",
			cat.BucketName, bStats.Duration.Seconds(), bStats.DedupPoints, bStats.WideRows,
			float64(bStats.DedupPoints)/math.Max(1, float64(bStats.WideRows)), bStats.ALPExceptions, rateM,
		)

		tableNames := make([]string, len(plans))
		for i, p := range plans {
			tableNames[i] = p.TableName
		}
		if compCount, cerr := st.CompressAllWideChunks(ctx, tableNames); cerr != nil {
			return cerr
		} else if compCount > 0 {
			log.Printf("  Compressed %d remaining wide chunk(s)", compCount)
		}

		log.Printf("  Reconciling signal & measurement metadata for %s...", cat.BucketName)
		if err := st.ReconcileWideSignalMetadata(ctx, plans, sd); err != nil {
			return err
		}
	}

	if !cf.skipRollups {
		log.Printf("=== Compressing %s.rollup_1m & %s.rollup_1h chunks ===", st.Schema, st.Schema)
		if compCount, cerr := st.CompressAllWideChunks(ctx, []string{"rollup_1m", "rollup_1h"}); cerr != nil {
			return cerr
		} else {
			log.Printf("  Compressed %d rollup chunk(s)", compCount)
		}
	}

	freeAfter, _ := diskguard.Check(cf.diskGuardPath, 0)
	dur := time.Since(tStart)
	log.Printf(
		"MIGRATION SUCCEEDED in %.1fs: total_dedup_pts=%d total_wide_rows=%d alp_exceptions=%d overall_rate=%.2fM pts/s disk_free=%.2f -> %.2f GiB",
		dur.Seconds(), grandPts, grandWideRows, grandExc,
		float64(grandPts)/math.Max(0.001, dur.Seconds())/1e6,
		freeBefore, freeAfter,
	)
	return nil
}

func runVerify(ctx context.Context, cf commonFlags) error {
	if cf.dbURL == "" {
		return fmt.Errorf("--db-url or TIMESCALE_URL is required")
	}
	targets, err := resolveTargets(cf)
	if err != nil {
		return err
	}
	chunkPolicy, err := buildChunkPolicy(cf)
	if err != nil {
		return err
	}
	shardFilter := config.ParseShardFilter(cf.shardsSpec)
	profOpts := buildProfileOptions(cf)

	st, err := store.Connect(ctx, cf.dbURL, cf.schema, 8)
	if err != nil {
		return err
	}
	defer st.Close()

	sd, err := st.LoadStringDict(ctx)
	if err != nil {
		return err
	}

	type verifyBucketOut struct {
		Bucket            string  `json:"bucket"`
		SignalsSum        int64   `json:"signals_point_sum"`
		LedgerSum         int64   `json:"ledger_dedup_sum"`
		Rollup1mSum       int64   `json:"rollup_1m_sum"`
		Rollup1hSum       int64   `json:"rollup_1h_sum"`
		SHAWindowsChecked int     `json:"sha_windows_checked"`
		SHAPointsChecked  int64   `json:"sha_points_checked"`
		SHAMismatches     int     `json:"sha_mismatches"`
		WideTablesGiB     float64 `json:"wide_tables_gib"`
		ExactMatch        bool    `json:"exact_match"`
	}
	type verifyReport struct {
		VerifiedAtUTC      string            `json:"verified_at_utc"`
		Schema             string            `json:"schema"`
		AllChecksPassed    bool              `json:"all_checks_passed"`
		TotalWideGiB       float64           `json:"total_wide_gib"`
		Rollup1mGiB        float64           `json:"rollup_1m_gib"`
		Rollup1hGiB        float64           `json:"rollup_1h_gib"`
		TotalChunks        int               `json:"total_chunks"`
		CompressedChunks   int               `json:"compressed_chunks"`
		ALPExceptions      int64             `json:"alp_exceptions"`
		QuarantinedSamples int64             `json:"quarantined_samples"`
		FreeDiskGiB        float64           `json:"free_disk_gib"`
		Buckets            []verifyBucketOut `json:"buckets"`
	}

	rep := verifyReport{
		VerifiedAtUTC:   time.Now().UTC().Format(time.RFC3339),
		Schema:          st.Schema,
		AllChecksPassed: true,
	}

	sch := st.Schema
	for _, t := range targets {
		cat, err := tsmscan.DiscoverBucket(cf.engineDir, t.SourceID, t.Name, t.RetentionPolicy, t.Description, shardFilter)
		if err != nil {
			return err
		}
		if err := tsmscan.ProfileBucketSignals(cat, profOpts); err != nil {
			return err
		}
		_, plans, err := st.ProvisionWideCatalog(ctx, cf.orgName, cat, chunkPolicy)
		if err != nil {
			return err
		}

		type sigLoc struct {
			table string
			spec  store.WideColumnSpec
			sig   *tsmscan.SignalEntry
		}
		locByID := make(map[int32]sigLoc)
		for _, p := range plans {
			for _, gp := range p.Groups {
				for i, sig := range gp.Signals {
					locByID[sig.SignalID] = sigLoc{table: p.TableName, spec: p.Columns[gp.ColIndex[i]], sig: sig}
				}
			}
		}

		var out verifyBucketOut
		out.Bucket = t.Name

		_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(SUM(s.point_count), 0)::bigint
			FROM %s.signals s JOIN %s.buckets b ON b.id = s.bucket_id
			WHERE b.name = $1
		`, sch, sch), t.Name).Scan(&out.SignalsSum)

		_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(SUM(dedup_count), 0)::bigint
			FROM %s.migration_ledger
			WHERE bucket_name = $1 AND sealed = true
		`, sch), t.Name).Scan(&out.LedgerSum)

		_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(SUM(r.sample_count), 0)::bigint
			FROM %s.rollup_1m r
			JOIN %s.signals s ON s.signal_id = r.signal_id
			JOIN %s.buckets b ON b.id = s.bucket_id
			WHERE b.name = $1
		`, sch, sch, sch), t.Name).Scan(&out.Rollup1mSum)

		_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(SUM(r.sample_count), 0)::bigint
			FROM %s.rollup_1h r
			JOIN %s.signals s ON s.signal_id = r.signal_id
			JOIN %s.buckets b ON b.id = s.bucket_id
			WHERE b.name = $1
		`, sch, sch, sch), t.Name).Scan(&out.Rollup1hSum)

		var ledgerNonTextSum int64
		_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT COALESCE(SUM(l.dedup_count), 0)::bigint
			FROM %s.migration_ledger l
			JOIN %s.signals s ON s.signal_id = l.signal_id
			WHERE l.bucket_name = $1 AND l.sealed = true AND s.value_type <> 'text'
		`, sch, sch), t.Name).Scan(&ledgerNonTextSum)

		var wideBytes int64
		for _, p := range plans {
			var b int64
			_ = st.Pool.QueryRow(ctx, `SELECT hypertable_size(format('%I.%I', $1, $2)::regclass)::bigint`, sch, p.TableName).Scan(&b)
			wideBytes += b
		}
		out.WideTablesGiB = float64(wideBytes) / (1024 * 1024 * 1024)
		rep.TotalWideGiB += out.WideTablesGiB

		rows, err := st.Pool.Query(ctx, fmt.Sprintf(`
			SELECT l.signal_id, l.day_start, l.dedup_count, l.sha256
			FROM %s.migration_ledger l
			WHERE l.bucket_name = $1 AND l.sealed = true AND l.dedup_count > 0 AND l.sha256 IS NOT NULL
			ORDER BY md5(l.signal_id::text || l.day_start::text)
			LIMIT $2
		`, sch), t.Name, cf.verifyWindows)
		if err != nil {
			return err
		}
		type winCheck struct {
			sigID int32
			day   time.Time
			count int64
			sha   string
		}
		var checks []winCheck
		for rows.Next() {
			var wc winCheck
			if err := rows.Scan(&wc.sigID, &wc.day, &wc.count, &wc.sha); err != nil {
				rows.Close()
				return err
			}
			checks = append(checks, wc)
		}
		rows.Close()

		for _, wc := range checks {
			loc, ok := locByID[wc.sigID]
			if !ok {
				continue
			}
			gotCount, gotSHA, verr := st.VerifyWindowDigestSQL(ctx, loc.table, loc.spec, loc.sig, sd, wc.day)
			if verr != nil {
				return verr
			}
			out.SHAWindowsChecked++
			out.SHAPointsChecked += gotCount
			if gotCount != wc.count || gotSHA != wc.sha {
				out.SHAMismatches++
				log.Printf("  [MISMATCH] %s sig=%d (%s.%s storage=%s scale=%d) day=%s: want (%d, %s) got (%d, %s)",
					t.Name, wc.sigID, loc.table, loc.spec.ColumnName, loc.spec.StorageType, loc.spec.ScalePow10,
					wc.day.Format("2006-01-02"), wc.count, wc.sha, gotCount, gotSHA)
			}
		}

		rollupMatch := cf.skipRollups || (out.Rollup1mSum == ledgerNonTextSum && out.Rollup1hSum == ledgerNonTextSum)
		out.ExactMatch = out.SignalsSum == out.LedgerSum && rollupMatch && out.SHAMismatches == 0
		if !out.ExactMatch {
			rep.AllChecksPassed = false
		}
		log.Printf(
			"[Verify %s] ledger=%d signals=%d r1m=%d r1h=%d sha_ok=%d/%d (%d pts) wide=%.3f GiB match=%v",
			out.Bucket, out.LedgerSum, out.SignalsSum, out.Rollup1mSum, out.Rollup1hSum,
			out.SHAWindowsChecked-out.SHAMismatches, out.SHAWindowsChecked, out.SHAPointsChecked,
			out.WideTablesGiB, out.ExactMatch,
		)
		rep.Buckets = append(rep.Buckets, out)
	}

	var r1mBytes, r1hBytes int64
	_ = st.Pool.QueryRow(ctx, `SELECT hypertable_size(format('%I.rollup_1m', $1)::regclass)::bigint`, sch).Scan(&r1mBytes)
	_ = st.Pool.QueryRow(ctx, `SELECT hypertable_size(format('%I.rollup_1h', $1)::regclass)::bigint`, sch).Scan(&r1hBytes)
	rep.Rollup1mGiB = float64(r1mBytes) / (1024 * 1024 * 1024)
	rep.Rollup1hGiB = float64(r1hBytes) / (1024 * 1024 * 1024)

	_ = st.Pool.QueryRow(ctx, `
		SELECT COUNT(*)::int, COUNT(*) FILTER (WHERE is_compressed)::int
		FROM timescaledb_information.chunks
		WHERE hypertable_schema = $1
	`, sch).Scan(&rep.TotalChunks, &rep.CompressedChunks)

	_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*)::bigint FROM %s.value_exceptions`, sch)).Scan(&rep.ALPExceptions)
	_ = st.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT COUNT(*)::bigint FROM %s.quarantined_samples`, sch)).Scan(&rep.QuarantinedSamples)
	rep.FreeDiskGiB, _ = diskguard.Check(cf.diskGuardPath, 0)

	if rep.TotalChunks != rep.CompressedChunks {
		rep.AllChecksPassed = false
	}

	outJSON, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(outJSON))
	if cf.jsonOut != "" {
		if err := os.WriteFile(cf.jsonOut, outJSON, 0o644); err != nil {
			return err
		}
	}
	if !rep.AllChecksPassed {
		return fmt.Errorf("one or more verification checks failed")
	}
	return nil
}
