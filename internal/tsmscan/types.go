package tsmscan

// StorageType constants describing the lossless physical column representation in TimescaleDB.
const (
	StorageF64     = "f64"
	StorageF32     = "f32"
	StorageI64     = "i64"
	StorageI32     = "i32"
	StorageI16     = "i16"
	StorageBool    = "bool"
	StorageText    = "text"
	StorageDictI16 = "dict_i16"
)

// SignalProfile describes the lossless physical column representation selected for a signal.
type SignalProfile struct {
	StorageType   string
	ScalePow10    int16
	IsDict        bool
	SampledPoints int
}
