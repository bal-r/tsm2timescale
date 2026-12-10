package tsmscan

import (
	"fmt"
	"math"
	"os"
	"strings"
	"sync"

	"github.com/influxdata/influxdb/v2/tsdb"
	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

// Pow10Table stores exact float64 powers of 10 for ALP scale_pow10 in [0..9].
var Pow10Table = [10]float64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
}

// MaxSafeALPInt bounds int64 scaled values so float64(iv) stays strictly inside 53-bit IEEE-754 exact integer range.
const MaxSafeALPInt = float64(1 << 52) // 4.5e15

// TryEncodeALP attempts bit-exact IEEE-754 fixed-point encoding for fv at 10^scalePow10.
// Returns (scaledInt, true) iff float64(scaledInt)/10^scalePow10 has identical IEEE-754 bits to fv
// (with -0.0 normalized to +0.0).
func TryEncodeALP(fv float64, scalePow10 int16) (int64, bool) {
	if math.IsNaN(fv) || math.IsInf(fv, 0) {
		return 0, false
	}
	if fv == 0 {
		return 0, true
	}
	if scalePow10 < 0 || int(scalePow10) >= len(Pow10Table) {
		return 0, false
	}
	scale := Pow10Table[scalePow10]
	scaled := fv * scale
	if math.Abs(scaled) >= MaxSafeALPInt {
		return 0, false
	}
	iv := int64(math.Round(scaled))
	if math.Float64bits(float64(iv)/scale) == math.Float64bits(fv) {
		return iv, true
	}
	return 0, false
}

// TryEncodeF32 attempts bit-exact float32 narrowing for fv.
func TryEncodeF32(fv float64) (float32, bool) {
	if math.IsNaN(fv) || math.IsInf(fv, 0) {
		return 0, false
	}
	if fv == 0 {
		return 0, true
	}
	f32 := float32(fv)
	if math.Float64bits(float64(f32)) == math.Float64bits(fv) {
		return f32, true
	}
	return 0, false
}

// ProfileOptions configures how ProfileBucketSignals selects physical column encodings.
type ProfileOptions struct {
	Workers            int
	DictFields         map[string]bool // Lowercased field names forced to dict_i16 (e.g. "quality")
	AutoDictMaxCard    int             // Max distinct values across sampled text blocks for auto dict_i16 (0 disables)
	AutoDictMinSamples int             // Min sampled text points before auto dict_i16 activates
}

// DefaultProfileOptions returns production-tested defaults (ALP + f32 + auto low-cardinality string dict).
func DefaultProfileOptions(workers int) ProfileOptions {
	if workers < 1 {
		workers = 4
	}
	return ProfileOptions{
		Workers:            workers,
		DictFields:         map[string]bool{"quality": true},
		AutoDictMaxCard:    32,
		AutoDictMinSamples: 50,
	}
}

// ProfileBucketSignals samples evenly distributed TSM blocks per signal in parallel
// to select the most compact 100% bit-exact lossless physical storage type (ALP scaled int64,
// exact float32, dictionary dict_i16, etc.) for every signal in cat.
func ProfileBucketSignals(cat *BucketCatalog, opts ProfileOptions) error {
	if len(cat.Signals) == 0 {
		return nil
	}
	workers := opts.Workers
	if workers < 1 {
		workers = 4
	}

	var floatIdxs []int
	var textIdxs []int
	for i, sig := range cat.Signals {
		switch sig.Parsed.ValueType {
		case ValueTypeBool:
			sig.Profile = SignalProfile{StorageType: StorageBool}
		case ValueTypeInt:
			sig.Profile = SignalProfile{StorageType: StorageI64}
		case ValueTypeText:
			if opts.DictFields[strings.ToLower(sig.Parsed.FieldName)] {
				sig.Profile = SignalProfile{StorageType: StorageDictI16, IsDict: true}
			} else if opts.AutoDictMaxCard > 0 {
				textIdxs = append(textIdxs, i)
			} else {
				sig.Profile = SignalProfile{StorageType: StorageText}
			}
		case ValueTypeFloat:
			floatIdxs = append(floatIdxs, i)
		default:
			sig.Profile = SignalProfile{StorageType: StorageText}
		}
	}

	if len(floatIdxs) == 0 && len(textIdxs) == 0 {
		return nil
	}

	pool := NewReaderPool(128)
	defer func() { _ = pool.Close() }()

	type profileJob struct {
		sigIdx  int
		isFloat bool
	}
	jobCh := make(chan profileJob, len(floatIdxs)+len(textIdxs))
	for _, idx := range floatIdxs {
		jobCh <- profileJob{sigIdx: idx, isFloat: true}
	}
	for _, idx := range textIdxs {
		jobCh <- profileJob{sigIdx: idx, isFloat: false}
	}
	close(jobCh)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)

	totalJobs := len(floatIdxs) + len(textIdxs)
	if workers > totalJobs {
		workers = totalJobs
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var flt tsdb.FloatArray
			var strs tsdb.StringArray
			var rawBuf []byte
			for job := range jobCh {
				sig := cat.Signals[job.sigIdx]
				var (
					prof SignalProfile
					err  error
				)
				if job.isFloat {
					prof, err = profileFloatSignal(pool, sig, &flt, &rawBuf)
				} else {
					prof, err = profileTextSignal(pool, sig, &strs, &rawBuf, opts.AutoDictMaxCard, opts.AutoDictMinSamples)
				}
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("profile signal %s: %w", string(sig.Parsed.CompositeKey), err)
					}
					errMu.Unlock()
					return
				}
				sig.Profile = prof
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func profileTextSignal(
	pool *ReaderPool,
	sig *SignalEntry,
	strs *tsdb.StringArray,
	rawBuf *[]byte,
	maxCard int,
	minSamples int,
) (SignalProfile, error) {
	if minSamples < 1 {
		minSamples = 50
	}
	distinct := make(map[string]struct{}, maxCard+1)
	total := 0
	totalLen := 0

	maxFiles := len(sig.Files)
	if maxFiles > 6 {
		maxFiles = 6
	}
	fileStep := 1
	if len(sig.Files) > maxFiles {
		fileStep = len(sig.Files) / maxFiles
		if fileStep < 1 {
			fileStep = 1
		}
	}

	sampledFiles := 0
	exceeded := false
	for fi := 0; fi < len(sig.Files) && sampledFiles < maxFiles && !exceeded; fi += fileStep {
		ref := sig.Files[fi]
		entries, _, err := pool.LookupEntriesAndTombstones(ref.File, sig.Parsed.CompositeKey)
		if err != nil {
			return SignalProfile{}, err
		}
		if len(entries) == 0 {
			continue
		}
		sampledFiles++

		f, err := os.Open(ref.File.Path)
		if err != nil {
			return SignalProfile{}, err
		}

		seenBI := map[int]bool{}
		var blockIndices []int
		for k := 0; k < 4; k++ {
			bi := (k * (len(entries) - 1)) / 3
			if !seenBI[bi] {
				seenBI[bi] = true
				blockIndices = append(blockIndices, bi)
			}
		}

		for _, bi := range blockIndices {
			if exceeded {
				break
			}
			e := entries[bi]
			if e.Size < 5 {
				continue
			}
			need := int(e.Size)
			if cap(*rawBuf) < need {
				*rawBuf = make([]byte, need)
			}
			buf := (*rawBuf)[:need]
			n, rerr := f.ReadAt(buf, e.Offset)
			if rerr != nil || n < need {
				continue
			}
			rawBlock := buf[4:]
			if len(rawBlock) == 0 || rawBlock[0] != tsm1.BlockString {
				continue
			}
			if derr := tsm1.DecodeStringArrayBlock(rawBlock, strs); derr != nil {
				continue
			}
			for _, sv := range strs.Values {
				total++
				totalLen += len(sv)
				if _, ok := distinct[sv]; !ok {
					distinct[strings.Clone(sv)] = struct{}{}
					if len(distinct) > maxCard {
						exceeded = true
						break
					}
				}
			}
		}
		_ = f.Close()
	}

	if !exceeded && total >= minSamples && len(distinct) > 0 && len(distinct) <= maxCard && (totalLen/total) >= 6 {
		return SignalProfile{
			StorageType:   StorageDictI16,
			IsDict:        true,
			SampledPoints: total,
		}, nil
	}
	return SignalProfile{
		StorageType:   StorageText,
		SampledPoints: total,
	}, nil
}

func profileFloatSignal(
	pool *ReaderPool,
	sig *SignalEntry,
	flt *tsdb.FloatArray,
	rawBuf *[]byte,
) (SignalProfile, error) {
	const maxScale = 6
	var scalePass [maxScale + 1]int
	f32Pass := 0
	total := 0

	// Pick up to 8 representative files and up to 5 evenly-spaced blocks each (~40,000 points).
	maxFiles := len(sig.Files)
	if maxFiles > 8 {
		maxFiles = 8
	}
	fileStep := 1
	if len(sig.Files) > maxFiles {
		fileStep = len(sig.Files) / maxFiles
		if fileStep < 1 {
			fileStep = 1
		}
	}

	hasFractional := false
	hasNonZero := false
	sampledFiles := 0
	for fi := 0; fi < len(sig.Files) && sampledFiles < maxFiles; fi += fileStep {
		ref := sig.Files[fi]
		entries, _, err := pool.LookupEntriesAndTombstones(ref.File, sig.Parsed.CompositeKey)
		if err != nil {
			return SignalProfile{}, err
		}
		if len(entries) == 0 {
			continue
		}
		sampledFiles++

		f, err := os.Open(ref.File.Path)
		if err != nil {
			return SignalProfile{}, err
		}

		// Sample up to 5 evenly distributed blocks per file (start, 25%, 50%, 75%, end).
		seenBI := map[int]bool{}
		var blockIndices []int
		for k := 0; k < 5; k++ {
			bi := (k * (len(entries) - 1)) / 4
			if !seenBI[bi] {
				seenBI[bi] = true
				blockIndices = append(blockIndices, bi)
			}
		}

		for _, bi := range blockIndices {
			e := entries[bi]
			if e.Size < 5 {
				continue
			}
			need := int(e.Size)
			if cap(*rawBuf) < need {
				*rawBuf = make([]byte, need)
			}
			buf := (*rawBuf)[:need]
			n, rerr := f.ReadAt(buf, e.Offset)
			if rerr != nil || n < need {
				continue
			}
			rawBlock := buf[4:]
			if len(rawBlock) == 0 || rawBlock[0] != tsm1.BlockFloat64 {
				continue
			}
			if derr := tsm1.DecodeFloatArrayBlock(rawBlock, flt); derr != nil {
				continue
			}
			for _, fv := range flt.Values {
				total++
				if fv != 0 {
					hasNonZero = true
				}
				if math.Trunc(fv) != fv {
					hasFractional = true
				}
				for s := int16(0); s <= maxScale; s++ {
					if _, ok := TryEncodeALP(fv, s); ok {
						scalePass[s]++
					}
				}
				if _, ok := TryEncodeF32(fv); ok {
					f32Pass++
				}
			}
		}
		_ = f.Close()
	}

	if total == 0 {
		return SignalProfile{StorageType: StorageF64}, nil
	}

	// Require 100% bit-exact pass on all sampled points so exceptions stay near zero.
	// If all sampled values were identically 0.0 (idle sensor), prefer f32 rather than
	// locking to integer scale=0 which could spill fractional ramp values later.
	if !hasNonZero {
		return SignalProfile{
			StorageType:   StorageF32,
			ScalePow10:    0,
			SampledPoints: total,
		}, nil
	}
	if !hasFractional && scalePass[0] == total {
		return SignalProfile{
			StorageType:   StorageI64,
			ScalePow10:    0,
			SampledPoints: total,
		}, nil
	}
	for s := int16(1); s <= maxScale; s++ {
		if scalePass[s] == total {
			return SignalProfile{
				StorageType:   StorageI64,
				ScalePow10:    s,
				SampledPoints: total,
			}, nil
		}
	}
	if f32Pass == total {
		return SignalProfile{
			StorageType:   StorageF32,
			ScalePow10:    0,
			SampledPoints: total,
		}, nil
	}
	return SignalProfile{
		StorageType:   StorageF64,
		ScalePow10:    0,
		SampledPoints: total,
	}, nil
}
