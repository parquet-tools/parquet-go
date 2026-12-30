package parquet

import (
	"time"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/schema"
	itypes "github.com/parquet-tools/parquet-go/internal/types"
)

// Variant represents an encoded Parquet VARIANT binary value with Metadata and Value ([]byte) fields.
type Variant = itypes.Variant

// ValueConfig holds options governing logical value conversion and parsing: Mode ([ValueMode]), EnforceUTF8 (bool), and Geospatial (*[GeospatialConfig]).
type ValueConfig = itypes.ValueConfig

// ValueMode is an int32 enum controlling whether logical values are interpreted or treated as raw physical values; provides IsValid and String methods.
type ValueMode = itypes.ValueMode

const (
	// ValueModeInterpreted parses and renders logical types in their canonical textual forms.
	ValueModeInterpreted ValueMode = itypes.ValueModeInterpreted
	// ValueModeRaw parses and renders raw physical values (base64 for byte-backed columns).
	ValueModeRaw ValueMode = itypes.ValueModeRaw
)

// GeospatialConfig controls how GEOMETRY and GEOGRAPHY WKB values are rendered and parsed.
// Fields: GeometryJSONMode (default [GeospatialModeHex]), GeographyJSONMode (default [GeospatialModeGeoJSON]),
// Reprojector ([GeospatialReprojector]), HybridUseBase64 (bool), GeoJSONAsFeature (default true), and CoordPrecision (int32, default 6, -1 disables rounding).
type GeospatialConfig = itypes.GeospatialConfig

// GeospatialOption configures a [GeospatialConfig].
type GeospatialOption = itypes.GeospatialOption

// GeospatialJSONMode is an int32 enum selecting the textual/JSON format for GEOMETRY and GEOGRAPHY values; provides a String method.
type GeospatialJSONMode = itypes.GeospatialJSONMode

const (
	// GeospatialModeHex renders geospatial values as WKB hex with CRS metadata.
	GeospatialModeHex GeospatialJSONMode = itypes.GeospatialModeHex
	// GeospatialModeBase64 renders geospatial values as base64 WKB with CRS metadata.
	GeospatialModeBase64 GeospatialJSONMode = itypes.GeospatialModeBase64
	// GeospatialModeGeoJSON renders geospatial values as GeoJSON geometries.
	GeospatialModeGeoJSON GeospatialJSONMode = itypes.GeospatialModeGeoJSON
	// GeospatialModeHybrid renders both GeoJSON and raw WKB representations.
	GeospatialModeHybrid GeospatialJSONMode = itypes.GeospatialModeHybrid
)

// GeospatialReprojector is func(crs string, geojson map[string]any) (map[string]any, bool),
// transforming a GeoJSON geometry from its source CRS to CRS84 (returning ok=false if unsupported).
type GeospatialReprojector = itypes.GeospatialReprojector

// BoundingBoxCalculator computes Parquet geospatial bounding box statistics over WKB geometries.
// Methods: AddPoint(x, y float64), AddWKB(wkb []byte) error, BoundsUnknown() bool, GetBounds() (minX, minY, maxX, maxY float64, ok bool), and Merge(other *BoundingBoxCalculator).
type BoundingBoxCalculator = itypes.BoundingBoxCalculator

// Base WKB geometry type codes (uint32, 1–7); compare against uint32(code % 1000) for full ISO codes returned by [WKBGeometryType] (such as 1001 for Point Z).
const (
	// WKBPoint identifies a WKB Point geometry (1).
	WKBPoint = itypes.WKBPoint
	// WKBLineString identifies a WKB LineString geometry (2).
	WKBLineString = itypes.WKBLineString
	// WKBPolygon identifies a WKB Polygon geometry (3).
	WKBPolygon = itypes.WKBPolygon
	// WKBMultiPoint identifies a WKB MultiPoint geometry (4).
	WKBMultiPoint = itypes.WKBMultiPoint
	// WKBMultiLineString identifies a WKB MultiLineString geometry (5).
	WKBMultiLineString = itypes.WKBMultiLineString
	// WKBMultiPolygon identifies a WKB MultiPolygon geometry (6).
	WKBMultiPolygon = itypes.WKBMultiPolygon
	// WKBGeometryCollection identifies a WKB GeometryCollection geometry (7).
	WKBGeometryCollection = itypes.WKBGeometryCollection
)

const (
	// JULIAN_DAY_OF_EPOCH is the Julian day number of the Unix epoch, 1970-01-01 (2440588).
	JULIAN_DAY_OF_EPOCH = itypes.JULIAN_DAY_OF_EPOCH
	// MICROS_PER_DAY is the number of microseconds in a day (86,400,000,000).
	MICROS_PER_DAY = itypes.MICROS_PER_DAY
)

var (
	// ErrInvalidSchemaElement reports a malformed or incomplete Parquet SchemaElement.
	ErrInvalidSchemaElement = itypes.ErrInvalidSchemaElement
	// ErrUnrenderable reports a column value that cannot be rendered under the active options.
	ErrUnrenderable = itypes.ErrUnrenderable
	// ErrUnsupportedValueMode reports an unknown [ValueMode].
	ErrUnsupportedValueMode = itypes.ErrUnsupportedValueMode
)

// DefaultGeospatialConfig returns a [GeospatialConfig] with default settings.
func DefaultGeospatialConfig() *GeospatialConfig {
	return itypes.DefaultGeospatialConfig()
}

// NewGeospatialConfig creates a [GeospatialConfig] with default settings modified by opts.
func NewGeospatialConfig(opts ...GeospatialOption) *GeospatialConfig {
	return itypes.NewGeospatialConfig(opts...)
}

// NewBoundingBoxCalculator creates a new [BoundingBoxCalculator].
func NewBoundingBoxCalculator() *BoundingBoxCalculator {
	return itypes.NewBoundingBoxCalculator()
}

// WithGeometryJSONMode sets the JSON mode for GEOMETRY columns (default [GeospatialModeHex]).
func WithGeometryJSONMode(m GeospatialJSONMode) GeospatialOption {
	return itypes.WithGeometryJSONMode(m)
}

// WithGeographyJSONMode sets the JSON mode for GEOGRAPHY columns (default [GeospatialModeGeoJSON]).
func WithGeographyJSONMode(m GeospatialJSONMode) GeospatialOption {
	return itypes.WithGeographyJSONMode(m)
}

// WithGeospatialCoordinatePrecision rounds GeoJSON coordinates to precision decimal places (default 6; -1 disables rounding).
func WithGeospatialCoordinatePrecision(precision int32) GeospatialOption {
	return itypes.WithGeospatialCoordinatePrecision(precision)
}

// WithGeospatialGeoJSONAsFeature toggles wrapping GeoJSON geometries in a Feature object (default true).
func WithGeospatialGeoJSONAsFeature(asFeature bool) GeospatialOption {
	return itypes.WithGeospatialGeoJSONAsFeature(asFeature)
}

// WithGeospatialHybridRawBase64 selects base64 (true) or hex (false, default) for raw WKB in hybrid mode.
func WithGeospatialHybridRawBase64(useBase64 bool) GeospatialOption {
	return itypes.WithGeospatialHybridRawBase64(useBase64)
}

// WithGeospatialReprojector registers a custom GeoJSON CRS reprojector; pass nil to disable.
func WithGeospatialReprojector(r GeospatialReprojector) GeospatialOption {
	return itypes.WithGeospatialReprojector(r)
}

// AnyToVariant encodes Go scalars, slices, maps, structs, and [Variant] values into a Parquet [Variant].
func AnyToVariant(v any) (Variant, error) {
	return itypes.AnyToVariant(v)
}

// ConvertVariantValue decodes a Parquet [Variant] into Go values, returning a base64 fallback alongside [ErrUnrenderable] for invalid data.
func ConvertVariantValue(v Variant) (any, error) {
	return itypes.ConvertVariantValue(v)
}

// ConvertBSONLogicalValue renders a BSON document to canonical MongoDB Extended JSON, returning a base64 fallback alongside [ErrUnrenderable] on error.
func ConvertBSONLogicalValue(val any) (any, error) {
	return itypes.RenderBSON(val)
}

// ConvertFloat16LogicalValue renders a 2-byte Parquet FLOAT16 value as a float32, reporting invalid values with [ErrUnrenderable].
func ConvertFloat16LogicalValue(val any) (any, error) {
	return itypes.RenderFloat16(val)
}

// ConvertGeographyLogicalValue renders a Parquet GEOGRAPHY WKB value according to geo and cfg (nil selects defaults).
func ConvertGeographyLogicalValue(val any, geo *format.GeographyType, cfg *GeospatialConfig) (any, error) {
	return itypes.RenderGeography(val, geo, cfg)
}

// ConvertGeometryLogicalValue renders a Parquet GEOMETRY WKB value according to geom and cfg (nil selects defaults).
func ConvertGeometryLogicalValue(val any, geom *format.GeometryType, cfg *GeospatialConfig) (any, error) {
	return itypes.RenderGeometry(val, geom, cfg)
}

// ConvertUUIDValue renders a 16-byte Parquet UUID value as a canonical hyphenated string, reporting invalid values with [ErrUnrenderable].
func ConvertUUIDValue(val any) (any, error) {
	return itypes.RenderUUID(val)
}

// Float32ToFloat16 encodes f32 as a 2-byte little-endian IEEE 754 binary16 byte slice (round to nearest, ties to even).
func Float32ToFloat16(f32 float32) []byte {
	return itypes.Float32ToFloat16(f32)
}

// TimeToINT96 encodes t to a 12-byte INT96 byte slice; days outside int32 Julian day range wrap.
func TimeToINT96(t time.Time) []byte {
	return itypes.TimeToINT96(t)
}

// JSONMapKeyValue restores the JSON scalar value (such as json.Number, bool, or string) of a map property name for the key column described by se.
func JSONMapKeyValue(key string, se *format.SchemaElement) (any, error) {
	return itypes.JSONMapKeyValue(key, se)
}

// ParseDateString parses an ISO-8601 date string ("2006-01-02") into days since the Unix epoch.
func ParseDateString(s string) (int32, error) {
	return itypes.ParseDateString(s)
}

// ParseFloat16String parses a numeric string into a 2-byte little-endian IEEE 754 binary16 byte slice.
func ParseFloat16String(s string) ([]byte, error) {
	return itypes.ParseFloat16String(s)
}

// ParseINT96String parses an RFC 3339 timestamp string (including negative or wide years) into a 12-byte INT96 byte slice.
func ParseINT96String(s string) ([]byte, error) {
	return itypes.ParseINT96String(s)
}

// ParseIntervalString parses an interval string such as "2 mon 3 day 4.500 sec" into a 12-byte INTERVAL byte slice.
func ParseIntervalString(s string) ([]byte, error) {
	return itypes.ParseIntervalString(s)
}

// ParseTimeString parses a clock string ("HH:MM:SS" or "HH:MM:SS.sssssssss") into nanoseconds since midnight.
func ParseTimeString(s string) (int64, error) {
	return itypes.ParseTimeString(s)
}

// TIMESTAMP_MICROSToISO8601 formats microsecond timestamps as ISO-8601 strings, appending "Z" only when adjustedToUTC is true.
func TIMESTAMP_MICROSToISO8601(micros int64, adjustedToUTC bool) string {
	return itypes.TIMESTAMP_MICROSToISO8601(micros, adjustedToUTC)
}

// TIMESTAMP_MICROSToTime converts microsecond timestamps to time.Time in time.UTC (ignoring adjustedToUTC).
func TIMESTAMP_MICROSToTime(micros int64, adjustedToUTC bool) time.Time {
	return itypes.TIMESTAMP_MICROSToTime(micros, adjustedToUTC)
}

// TIMESTAMP_MILLISToISO8601 formats millisecond timestamps as ISO-8601 strings, appending "Z" only when adjustedToUTC is true.
func TIMESTAMP_MILLISToISO8601(millis int64, adjustedToUTC bool) string {
	return itypes.TIMESTAMP_MILLISToISO8601(millis, adjustedToUTC)
}

// TIMESTAMP_MILLISToTime converts millisecond timestamps to time.Time in time.UTC (ignoring adjustedToUTC).
func TIMESTAMP_MILLISToTime(millis int64, adjustedToUTC bool) time.Time {
	return itypes.TIMESTAMP_MILLISToTime(millis, adjustedToUTC)
}

// TIMESTAMP_NANOSToISO8601 formats nanosecond timestamps as ISO-8601 strings, appending "Z" only when adjustedToUTC is true.
func TIMESTAMP_NANOSToISO8601(nanos int64, adjustedToUTC bool) string {
	return itypes.TIMESTAMP_NANOSToISO8601(nanos, adjustedToUTC)
}

// TIMESTAMP_NANOSToTime converts nanosecond timestamps to time.Time in time.UTC (ignoring adjustedToUTC).
func TIMESTAMP_NANOSToTime(nanos int64, adjustedToUTC bool) time.Time {
	return itypes.TIMESTAMP_NANOSToTime(nanos, adjustedToUTC)
}

// TIME_MICROSToTimeFormat formats microsecond times as HH:MM:SS.ffffff.
func TIME_MICROSToTimeFormat(micros int64) string {
	return itypes.TIME_MICROSToTimeFormat(micros)
}

// TIME_MILLISToTimeFormat formats millisecond times as HH:MM:SS.mmm.
func TIME_MILLISToTimeFormat(millis int32) string {
	return itypes.TIME_MILLISToTimeFormat(millis)
}

// TimeToTIMESTAMP_MICROS encodes t as microseconds since epoch (instant if adjustedToUTC, wall clock otherwise), wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_MICROS(t time.Time, adjustedToUTC bool) (int64, error) {
	return itypes.TimeToTIMESTAMP_MICROS(t, adjustedToUTC)
}

// TimeToTIMESTAMP_MILLIS encodes t as milliseconds since epoch (instant if adjustedToUTC, wall clock otherwise), wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_MILLIS(t time.Time, adjustedToUTC bool) (int64, error) {
	return itypes.TimeToTIMESTAMP_MILLIS(t, adjustedToUTC)
}

// TimeToTIMESTAMP_NANOS encodes t as nanoseconds since epoch (instant if adjustedToUTC, wall clock otherwise), wrapping strconv.ErrRange on overflow.
func TimeToTIMESTAMP_NANOS(t time.Time, adjustedToUTC bool) (int64, error) {
	return itypes.TimeToTIMESTAMP_NANOS(t, adjustedToUTC)
}

// TimeToTIME_MICROS converts t to microseconds since midnight, converting to UTC first when adjustedToUTC is true.
func TimeToTIME_MICROS(t time.Time, adjustedToUTC bool) int64 {
	return itypes.TimeToTIME_MICROS(t, adjustedToUTC)
}

// TimeToTIME_MILLIS converts t to milliseconds since midnight, converting to UTC first when adjustedToUTC is true.
func TimeToTIME_MILLIS(t time.Time, adjustedToUTC bool) int64 {
	return itypes.TimeToTIME_MILLIS(t, adjustedToUTC)
}

// NewValueConfig builds a [ValueConfig] with default values modified by opts.
func NewValueConfig(opts ...ValueOption) *ValueConfig {
	return itypes.NewValueConfig(collectValueOpts(opts)...)
}

// ConvertValue renders a Parquet column value according to se and opts, returning a substitute alongside [ErrUnrenderable] on unrenderable data.
func ConvertValue(val any, se *format.SchemaElement, opts ...ValueOption) (any, error) {
	return itypes.ConvertValue(val, se, collectValueOpts(opts)...)
}

// StrToParquetTypeWithLogical scans a string to a Parquet physical value honoring its logical type and opts.
func StrToParquetTypeWithLogical(s string, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType, length, scale int32, opts ...ValueOption) (any, error) {
	v, err := itypes.StrToParquetTypeWithLogical(s, pT, cT, lT, int(length), int(scale), collectValueOpts(opts)...)
	return physicalValue(v, pT, cT, lT), err
}

// DecodeINT96 decodes a 12-byte INT96 timestamp from either a string or []byte to UTC.
func DecodeINT96[T ~string | ~[]byte](int96 T) (time.Time, error) {
	return itypes.DecodeINT96(int96)
}

// INT96ToTime is an alias of [DecodeINT96], decoding a 12-byte INT96 timestamp to UTC.
func INT96ToTime[T ~string | ~[]byte](int96 T) (time.Time, error) { return DecodeINT96(int96) }

// StrToParquetType parses a string into a physical Parquet value.
func StrToParquetType(s string, pT *format.Type, cT *format.ConvertedType, length, scale int32) (any, error) {
	v, err := itypes.StrToParquetType(s, pT, cT, int(length), int(scale))
	return physicalValue(v, pT, cT, nil), err
}

// InterfaceToParquetType converts a Go value to its physical Parquet representation.
func InterfaceToParquetType(src any, pT *format.Type) (any, error) {
	return itypes.InterfaceToParquetType(src, pT)
}

// InterfaceToParquetTypeWithLogical converts a Go value with logical bounds checks.
func InterfaceToParquetTypeWithLogical(src any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) (any, error) {
	return itypes.InterfaceToParquetTypeWithLogical(src, pT, cT, lT)
}

// String parsers also feed the writer, which uses immutable dictionary keys.
func physicalValue(v any, pT *format.Type, cT *format.ConvertedType, lT *format.LogicalType) any {
	s, ok := v.(string)
	if !ok || pT == nil || !schema.IsByteBacked(*pT) {
		return v
	}
	if schema.IsText(&format.SchemaElement{Type: pT, ConvertedType: cT, LogicalType: lT}) {
		return s
	}
	return []byte(s)
}
