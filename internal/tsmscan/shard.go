package tsmscan

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

// FileMeta describes a single read-only .tsm file within a bucket shard.
type FileMeta struct {
	ID            int
	ShardID       string
	ShardNum      int64
	FileName      string // e.g. "000028365-000001403.tsm"
	Path          string
	SizeBytes     int64
	Priority      int // Higher value wins on equal timestamp (LWW)
	MinTime       int64
	MaxTime       int64
	HasTombstones bool
}

// SignalFileRef records that a specific .tsm file contains blocks for a SignalEntry.
type SignalFileRef struct {
	File    *FileMeta
	MinTime int64
	MaxTime int64
}

// SignalEntry represents a unique (series_key, value_type) signal discovered across a bucket's TSM files.
type SignalEntry struct {
	Parsed        ParsedKey
	SignalID      int32         // Populated by TimescaleDB store before migrate/verify
	MeasurementID int32         // Wide measurement hypertable ID
	SeriesGroupID int32         // Entity/tagset group inside wide table (0 for single-machine wide tables)
	ColumnName    string        // Validated physical column identifier in wide table
	Profile       SignalProfile // Lossless storage type + ALP scale_pow10 selected by profiler
	MinTime       int64
	MaxTime       int64
	Files         []SignalFileRef // Sorted in DESCENDING File.Priority order (winner first)
}

// ShardSummary holds per-shard file inventory metadata.
type ShardSummary struct {
	ShardID   string
	ShardNum  int64
	TSMCount  int
	SizeBytes int64
	MinTime   int64
	MaxTime   int64
}

// BucketCatalog holds the discovered read-only TSM file & signal inventory for one bucket.
type BucketCatalog struct {
	SourceBucketID string
	BucketName     string
	Description    string
	Shards         []ShardSummary
	Files          []*FileMeta
	Signals        []*SignalEntry // Sorted lexicographically by CompositeKey, then ValueType
	TotalTSMBytes  int64
	WALBytes       int64
}

// VerifyEmptyWAL asserts that all WAL files under walDir have 0 bytes (or walDir does not exist).
func VerifyEmptyWAL(walDir string, shardFilter map[string]bool) (int64, int, error) {
	info, err := os.Stat(walDir)
	if os.IsNotExist(err) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("stat WAL dir %q: %w", walDir, err)
	}
	if !info.IsDir() {
		return 0, 0, fmt.Errorf("WAL path %q is not a directory", walDir)
	}

	var totalBytes int64
	var fileCount int
	err = filepath.WalkDir(walDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if shardFilter != nil {
			shardID := filepath.Base(filepath.Dir(path))
			if !shardFilter[shardID] {
				return nil
			}
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		fileCount++
		totalBytes += fi.Size()
		if fi.Size() > 0 {
			return fmt.Errorf("non-empty WAL file %q (%d bytes): quiesce InfluxDB before migration", path, fi.Size())
		}
		return nil
	})
	return totalBytes, fileCount, err
}

type rawKeyType struct {
	key       []byte
	blockType byte
}

type inspectedTSM struct {
	shardIdx      int
	shardID       string
	shardNum      int64
	fileName      string
	fullPath      string
	sizeBytes     int64
	priority      int
	minTime       int64
	maxTime       int64
	hasTombstones bool
	keys          []rawKeyType
	err           error
}

// DiscoverBucket indexes all .tsm trailers in <engineDir>/data/<sourceBucketID>/<retentionPolicy>
// in parallel using read-only os.Open + tsm1.NewTSMReader + O(1) KeyAt (NEVER FileStore.Open),
// closing each TSMReader immediately so discovery finishes in seconds with <150 MB RAM.
func DiscoverBucket(
	engineDir string,
	sourceBucketID string,
	bucketName string,
	retentionPolicy string,
	description string,
	shardFilter map[string]bool,
) (*BucketCatalog, error) {
	if strings.TrimSpace(retentionPolicy) == "" {
		retentionPolicy = "autogen"
	}
	walDir := filepath.Join(engineDir, "wal", sourceBucketID)
	walBytes, _, err := VerifyEmptyWAL(walDir, shardFilter)
	if err != nil {
		return nil, err
	}

	rpDir := filepath.Join(engineDir, "data", sourceBucketID, retentionPolicy)
	shardDirs, err := os.ReadDir(rpDir)
	if err != nil {
		return nil, fmt.Errorf("read retention policy dir %q: %w", rpDir, err)
	}

	type rawShard struct {
		id       string
		num      int64
		path     string
		tsmNames []string
	}
	var shards []rawShard
	for _, d := range shardDirs {
		if !d.IsDir() {
			continue
		}
		sid := d.Name()
		if shardFilter != nil && !shardFilter[sid] {
			continue
		}
		num, err := strconv.ParseInt(sid, 10, 64)
		if err != nil {
			num = 0
		}
		sPath := filepath.Join(rpDir, sid)
		dirEntries, err := os.ReadDir(sPath)
		if err != nil {
			return nil, fmt.Errorf("read shard dir %q: %w", sPath, err)
		}
		var names []string
		for _, de := range dirEntries {
			if !de.IsDir() && strings.HasSuffix(de.Name(), ".tsm") {
				names = append(names, de.Name())
			}
		}
		if len(names) == 0 {
			continue
		}
		// Sort lexicographically by "%09d-%09d.tsm" so later files get higher Priority (matching InfluxDB Values.Merge LWW).
		sort.Strings(names)
		shards = append(shards, rawShard{
			id:       sid,
			num:      num,
			path:     sPath,
			tsmNames: names,
		})
	}
	sort.Slice(shards, func(i, j int) bool {
		if shards[i].num != shards[j].num {
			return shards[i].num < shards[j].num
		}
		return shards[i].id < shards[j].id
	})

	var tasks []inspectedTSM
	nextPriority := 1
	for sIdx, sh := range shards {
		for _, fname := range sh.tsmNames {
			tasks = append(tasks, inspectedTSM{
				shardIdx: sIdx,
				shardID:  sh.id,
				shardNum: sh.num,
				fileName: fname,
				fullPath: filepath.Join(sh.path, fname),
				priority: nextPriority,
			})
			nextPriority++
		}
	}

	// Inspect TSM trailers concurrently across bounded workers, closing each mmap immediately!
	numWorkers := runtime.NumCPU()
	if numWorkers > 8 {
		numWorkers = 8
	}
	if numWorkers < 1 {
		numWorkers = 1
	}
	if len(tasks) > 0 {
		jobCh := make(chan int, len(tasks))
		for i := range tasks {
			jobCh <- i
		}
		close(jobCh)

		var wg sync.WaitGroup
		if numWorkers > len(tasks) {
			numWorkers = len(tasks)
		}
		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range jobCh {
					t := &tasks[idx]
					f, err := os.Open(t.fullPath) // Strictly O_RDONLY
					if err != nil {
						t.err = fmt.Errorf("open TSM read-only %q: %w", t.fullPath, err)
						return
					}
					fi, err := f.Stat()
					if err != nil {
						_ = f.Close()
						t.err = fmt.Errorf("stat TSM %q: %w", t.fullPath, err)
						return
					}
					reader, err := tsm1.NewTSMReader(f)
					if err != nil {
						_ = f.Close()
						t.err = fmt.Errorf("NewTSMReader %q: %w", t.fullPath, err)
						return
					}

					t.sizeBytes = fi.Size()
					t.minTime, t.maxTime = reader.TimeRange()
					t.hasTombstones = reader.HasTombstones()
					kc := reader.KeyCount()
					t.keys = make([]rawKeyType, 0, kc)
					for ki := 0; ki < kc; ki++ {
						rk, bt := reader.KeyAt(ki)
						keyCopy := make([]byte, len(rk))
						copy(keyCopy, rk)
						t.keys = append(t.keys, rawKeyType{key: keyCopy, blockType: bt})
					}
					if err := reader.Close(); err != nil {
						t.err = fmt.Errorf("close TSMReader %q: %w", t.fullPath, err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}

	cat := &BucketCatalog{
		SourceBucketID: sourceBucketID,
		BucketName:     bucketName,
		Description:    description,
		WALBytes:       walBytes,
		Shards:         make([]ShardSummary, len(shards)),
	}
	for i, sh := range shards {
		cat.Shards[i] = ShardSummary{
			ShardID:  sh.id,
			ShardNum: sh.num,
		}
	}

	type sigKey struct {
		comp string
		vt   string
	}
	sigMap := make(map[sigKey]*SignalEntry)

	for i := range tasks {
		t := &tasks[i]
		if t.err != nil {
			return nil, t.err
		}
		fm := &FileMeta{
			ID:            len(cat.Files),
			ShardID:       t.shardID,
			ShardNum:      t.shardNum,
			FileName:      t.fileName,
			Path:          t.fullPath,
			SizeBytes:     t.sizeBytes,
			Priority:      t.priority,
			MinTime:       t.minTime,
			MaxTime:       t.maxTime,
			HasTombstones: t.hasTombstones,
		}
		cat.Files = append(cat.Files, fm)
		cat.TotalTSMBytes += t.sizeBytes

		shSum := &cat.Shards[t.shardIdx]
		if shSum.TSMCount == 0 || t.minTime < shSum.MinTime {
			shSum.MinTime = t.minTime
		}
		if shSum.TSMCount == 0 || t.maxTime > shSum.MaxTime {
			shSum.MaxTime = t.maxTime
		}
		shSum.TSMCount++
		shSum.SizeBytes += t.sizeBytes

		for _, kt := range t.keys {
			vt, err := MapBlockType(kt.blockType)
			if err != nil {
				return nil, fmt.Errorf("%s key %q: %w", t.fullPath, string(kt.key), err)
			}
			sk := sigKey{comp: string(kt.key), vt: vt}
			se, ok := sigMap[sk]
			if !ok {
				parsed, err := ParseCompositeKey(kt.key, kt.blockType)
				if err != nil {
					return nil, fmt.Errorf("%s parse key: %w", t.fullPath, err)
				}
				se = &SignalEntry{
					Parsed:  parsed,
					MinTime: t.minTime,
					MaxTime: t.maxTime,
				}
				sigMap[sk] = se
			} else {
				if t.minTime < se.MinTime {
					se.MinTime = t.minTime
				}
				if t.maxTime > se.MaxTime {
					se.MaxTime = t.maxTime
				}
			}
			se.Files = append(se.Files, SignalFileRef{
				File:    fm,
				MinTime: t.minTime,
				MaxTime: t.maxTime,
			})
		}
		// Release temporary key slice memory early.
		t.keys = nil
	}

	cat.Signals = make([]*SignalEntry, 0, len(sigMap))
	for _, se := range sigMap {
		sort.Slice(se.Files, func(i, j int) bool {
			return se.Files[i].File.Priority > se.Files[j].File.Priority
		})
		cat.Signals = append(cat.Signals, se)
	}
	sort.Slice(cat.Signals, func(i, j int) bool {
		cmp := bytes.Compare(cat.Signals[i].Parsed.CompositeKey, cat.Signals[j].Parsed.CompositeKey)
		if cmp != 0 {
			return cmp < 0
		}
		return cat.Signals[i].Parsed.ValueType < cat.Signals[j].Parsed.ValueType
	})

	return cat, nil
}

// ActiveUTCDays returns all sorted 00:00:00 UTC day start timestamps (in Unix nanoseconds)
// within [minValidNs, maxValidNs) where at least one TSM file in cat overlaps that day.
func (cat *BucketCatalog) ActiveUTCDays(minValidNs, maxValidNs int64) []int64 {
	const dayNs = int64(86_400_000_000_000)
	daySet := make(map[int64]struct{})
	for _, fm := range cat.Files {
		lo := fm.MinTime
		hi := fm.MaxTime
		if hi < minValidNs || lo >= maxValidNs {
			continue
		}
		if lo < minValidNs {
			lo = minValidNs
		}
		if hi >= maxValidNs {
			hi = maxValidNs - 1
		}
		for d := FloorUTCDay(lo); d <= FloorUTCDay(hi); d += dayNs {
			daySet[d] = struct{}{}
		}
	}
	days := make([]int64, 0, len(daySet))
	for d := range daySet {
		days = append(days, d)
	}
	sort.Slice(days, func(i, j int) bool { return days[i] < days[j] })
	return days
}

// ReaderPool manages a small, thread-safe LRU cache of read-only *tsm1.TSMReader handles
// used ONLY for short-lived index & tombstone lookups (never holding full 2 GB mmaps pinned
// during block streaming, keeping Windows WorkingSet64 flat under 250 MB!).
type ReaderPool struct {
	mu      sync.Mutex
	maxOpen int
	open    map[int]*poolItem
	clock   uint64
}

type poolItem struct {
	reader   *tsm1.TSMReader
	lastUsed uint64
	pinned   int
}

// NewReaderPool creates a bounded thread-safe read-only TSMReader index cache.
func NewReaderPool(maxOpen int) *ReaderPool {
	if maxOpen < 2 {
		maxOpen = 2
	}
	return &ReaderPool{
		maxOpen: maxOpen,
		open:    make(map[int]*poolItem, maxOpen),
	}
}

// LookupEntriesAndTombstones looks up IndexEntries and TombstoneRanges for key in fm
// via tsm1.NewTSMReader and immediately releases the pin so the LRU stays strictly bounded.
func (p *ReaderPool) LookupEntriesAndTombstones(fm *FileMeta, key []byte) ([]tsm1.IndexEntry, []tsm1.TimeRange, error) {
	r, err := p.acquire(fm)
	if err != nil {
		return nil, nil, err
	}
	defer p.release(fm)

	entries := r.Entries(key)
	var tombs []tsm1.TimeRange
	if fm.HasTombstones && len(entries) > 0 {
		tombs = r.TombstoneRange(key)
	}
	return entries, tombs, nil
}

func (p *ReaderPool) acquire(fm *FileMeta) (*tsm1.TSMReader, error) {
	p.mu.Lock()
	p.clock++
	if item, ok := p.open[fm.ID]; ok {
		item.lastUsed = p.clock
		item.pinned++
		r := item.reader
		p.mu.Unlock()
		return r, nil
	}
	p.evictLocked()
	p.mu.Unlock()

	// Open TSMReader outside p.mu so concurrent workers never serialize on index trailer parsing.
	f, err := os.Open(fm.Path) // Strictly O_RDONLY
	if err != nil {
		return nil, fmt.Errorf("open TSM read-only %q: %w", fm.Path, err)
	}
	r, err := tsm1.NewTSMReader(f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("NewTSMReader %q: %w", fm.Path, err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.clock++
	if existing, ok := p.open[fm.ID]; ok {
		_ = r.Close()
		existing.lastUsed = p.clock
		existing.pinned++
		return existing.reader, nil
	}
	p.evictLocked()
	p.open[fm.ID] = &poolItem{
		reader:   r,
		lastUsed: p.clock,
		pinned:   1,
	}
	return r, nil
}

func (p *ReaderPool) release(fm *FileMeta) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if item, ok := p.open[fm.ID]; ok && item.pinned > 0 {
		item.pinned--
	}
	p.evictLocked()
}

func (p *ReaderPool) evictLocked() {
	for len(p.open) >= p.maxOpen {
		evictID := -1
		var oldest uint64 = ^uint64(0)
		for id, item := range p.open {
			if item.pinned == 0 && item.lastUsed < oldest {
				oldest = item.lastUsed
				evictID = id
			}
		}
		if evictID == -1 {
			break
		}
		victim := p.open[evictID]
		delete(p.open, evictID)
		_ = victim.reader.Close()
	}
}

// Close closes all cached TSMReaders.
func (p *ReaderPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	for id, item := range p.open {
		if err := item.reader.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(p.open, id)
	}
	return firstErr
}
