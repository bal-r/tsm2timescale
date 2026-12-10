package tsmscan

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/influxdata/influxdb/v2/models"
	"github.com/influxdata/influxdb/v2/tsdb/engine/tsm1"
)

// ValueType strings matching historian.signals.value_type CHECK constraint.
const (
	ValueTypeFloat = "f64"
	ValueTypeInt   = "i64"
	ValueTypeBool  = "bool"
	ValueTypeText  = "text"
)

// ParsedKey holds the canonical signal identity decoded from a TSM composite key.
type ParsedKey struct {
	CompositeKey []byte            // Raw TSM key bytes ("measurement,tags#!~#field") stored in signals.series_key
	Measurement  string            // Unescaped measurement name
	Tags         map[string]string // Unescaped tag key-value pairs
	TagsJSON     []byte            // Canonical JSON encoding of Tags
	FieldName    string            // Field name after #!~#
	ValueType    string            // 'f64' | 'i64' | 'bool' | 'text'
	BlockType    byte              // Raw tsm1.Block* type byte
}

// MapBlockType maps a TSM block type constant to historian.signals.value_type.
func MapBlockType(blockType byte) (string, error) {
	switch blockType {
	case tsm1.BlockFloat64:
		return ValueTypeFloat, nil
	case tsm1.BlockInteger, tsm1.BlockUnsigned:
		return ValueTypeInt, nil
	case tsm1.BlockBoolean:
		return ValueTypeBool, nil
	case tsm1.BlockString:
		return ValueTypeText, nil
	default:
		return "", fmt.Errorf("unsupported TSM block type %d", blockType)
	}
}

// ParseCompositeKey splits a TSM composite key ("measurement,k=v#!~#field") using InfluxDB's
// native line-protocol key parser so escaped tag characters (\=, \,, \ ) unescape identically.
func ParseCompositeKey(composite []byte, blockType byte) (ParsedKey, error) {
	vt, err := MapBlockType(blockType)
	if err != nil {
		return ParsedKey{}, err
	}

	keyCopy := make([]byte, len(composite))
	copy(keyCopy, composite)

	seriesPart, fieldPart := tsm1.SeriesAndFieldFromCompositeKey(keyCopy)
	if len(fieldPart) == 0 {
		return ParsedKey{}, fmt.Errorf("composite key %q missing field name", string(composite))
	}

	measBytes, parsedTags := models.ParseKeyBytes(seriesPart)
	if len(measBytes) == 0 {
		return ParsedKey{}, fmt.Errorf("composite key %q missing measurement name", string(composite))
	}

	tagsMap := make(map[string]string, len(parsedTags))
	for _, kv := range parsedTags {
		tagsMap[string(kv.Key)] = string(kv.Value)
	}
	tagsJSON, err := json.Marshal(tagsMap)
	if err != nil {
		return ParsedKey{}, fmt.Errorf("marshal tags for %q: %w", string(composite), err)
	}

	return ParsedKey{
		CompositeKey: keyCopy,
		Measurement:  string(measBytes),
		Tags:         tagsMap,
		TagsJSON:     tagsJSON,
		FieldName:    string(fieldPart),
		ValueType:    vt,
		BlockType:    blockType,
	}, nil
}

// SplitUnixNano losslessly decomposes a Unix nanosecond timestamp into:
//   - ts: UTC time truncated (floored) to microsecond resolution
//   - tsNs: sub-microsecond nanosecond remainder in [0, 999]
//
// Round-trip invariant: ts.UnixMicro()*1000 + int64(tsNs) == ns for all int64 ns.
func SplitUnixNano(ns int64) (ts time.Time, tsNs int16) {
	rem := ns % 1000
	if rem < 0 {
		rem += 1000
	}
	us := (ns - rem) / 1000
	return time.UnixMicro(us).UTC(), int16(rem)
}

// JoinUnixNano reconstructs the exact int64 Unix nanosecond timestamp from (ts, tsNs).
func JoinUnixNano(ts time.Time, tsNs int16) int64 {
	return ts.UTC().UnixMicro()*1000 + int64(tsNs)
}

// FloorUTCDay returns the 00:00:00 UTC day boundary (in Unix nanoseconds) containing ns.
func FloorUTCDay(ns int64) int64 {
	const dayNs = int64(24 * time.Hour)
	rem := ns % dayNs
	if rem < 0 {
		rem += dayNs
	}
	return ns - rem
}
