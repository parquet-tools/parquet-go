package parquet_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

func TestBinaryOutputs(t *testing.T) {
	ts := time.Unix(123, 456).UTC()
	raw := parquet.TimeToINT96(ts)
	require.IsType(t, []byte{}, raw)
	got, err := parquet.DecodeINT96(raw)
	require.NoError(t, err)
	require.Equal(t, ts, got)
	require.Equal(t, []byte{0, 60}, parquet.Float32ToFloat16(1))
	pt := format.Type_BYTE_ARRAY
	v, err := parquet.StrToParquetType("YWJj", &pt, nil, 0, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), v)
}

func TestBinaryConversions(t *testing.T) {
	pt := format.Type_BYTE_ARRAY
	utf8 := format.ConvertedType_UTF8
	text := &format.LogicalType{STRING: format.NewStringType()}
	enum := &format.LogicalType{ENUM: format.NewEnumType()}
	for _, tc := range []struct {
		name      string
		converted *format.ConvertedType
		logical   *format.LogicalType
		want      any
	}{
		{"binary", nil, nil, []byte("abc")},
		{"legacy UTF8", &utf8, nil, "abc"},
		{"STRING", nil, text, "abc"},
		{"ENUM", nil, enum, "abc"},
		{"converted ENUM", format.ConvertedTypePtr(format.ConvertedType_ENUM), nil, "abc"},
		{"JSON", nil, &format.LogicalType{JSON: format.NewJsonType()}, "abc"},
		{"converted JSON", format.ConvertedTypePtr(format.ConvertedType_JSON), nil, "abc"},
		{"logical overrides legacy", &utf8, &format.LogicalType{BSON: format.NewBsonType()}, []byte("abc")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := parquet.InterfaceToParquetTypeWithLogical([]byte("abc"), &pt, tc.converted, tc.logical)
			require.NoError(t, err)
			require.Equal(t, tc.want, v)
		})
	}
	fixed := format.Type_FIXED_LEN_BYTE_ARRAY
	v, err := parquet.InterfaceToParquetType("abc", &fixed)
	require.NoError(t, err)
	require.Equal(t, []byte("abc"), v)
	raw, err := parquet.ParseFloat16String("1")
	require.NoError(t, err)
	require.Equal(t, []byte{0, 60}, raw)
	v, err = parquet.StrToParquetTypeWithLogical("1", &fixed, nil, &format.LogicalType{FLOAT16: format.NewFloat16Type()}, 2, 0)
	require.NoError(t, err)
	require.Equal(t, raw, v)
	interval, err := parquet.ParseIntervalString("1 day")
	require.NoError(t, err)
	intervalText, err := parquet.FormatInterval(interval)
	require.NoError(t, err)
	require.Equal(t, "1 day", intervalText)
	ts, err := parquet.ParseINT96String("2000-01-01T00:00:00Z")
	require.NoError(t, err)
	got, err := parquet.INT96ToTime(ts)
	require.NoError(t, err)
	require.Equal(t, 2000, got.Year())
}

func TestFixedWidthAPI(t *testing.T) {
	var scale int32 = 2
	integerText, err := parquet.DECIMAL_INT_ToString(123, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", integerText)
	binaryText, err := parquet.DECIMAL_BYTE_ARRAY_ToString([]byte{123}, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", binaryText)
	decimalNumber, err := parquet.ConvertDecimalValue(int32(123), format.TypePtr(format.Type_INT32), 3, scale)
	require.NoError(t, err)
	require.Equal(t, json.Number("1.23"), decimalNumber)
	integerBytes, err := parquet.StrIntToBinary("123", "BigEndian", scale, true)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 123}, integerBytes)
	decimalText, err := parquet.FormatDecimalBytes([]byte{123}, 3, scale)
	require.NoError(t, err)
	require.Equal(t, "1.23", decimalText)
}

func TestGeospatialAndTimeHelpers(t *testing.T) {
	reproj := func(_ string, gj map[string]any) (map[string]any, bool) { return gj, true }
	cfg := parquet.NewGeospatialConfig(
		parquet.WithGeographyJSONMode(parquet.GeospatialModeHybrid),
		parquet.WithGeospatialCoordinatePrecision(4),
		parquet.WithGeospatialHybridRawBase64(true),
		parquet.WithGeospatialReprojector(reproj),
	)
	require.Equal(t, parquet.GeospatialModeHybrid, cfg.GeographyJSONMode)
	require.Equal(t, int32(4), cfg.CoordPrecision)
	require.True(t, cfg.HybridUseBase64)
	require.NotNil(t, cfg.Reprojector)

	bb := parquet.NewBoundingBoxCalculator()
	bb.AddPoint(1, 2)
	bb.AddPoint(3, 4)
	minX, minY, maxX, maxY, ok := bb.GetBounds()
	require.True(t, ok)
	require.Equal(t, []float64{1, 2, 3, 4}, []float64{minX, minY, maxX, maxY})

	keyVal, err := parquet.JSONMapKeyValue("42", &format.SchemaElement{Type: format.TypePtr(format.Type_INT32)})
	require.NoError(t, err)
	require.Equal(t, json.Number("42"), keyVal)

	days, err := parquet.ParseDateString("1970-01-02")
	require.NoError(t, err)
	require.Equal(t, int32(1), days)

	ns, err := parquet.ParseTimeString("01:02:03.000000004")
	require.NoError(t, err)
	require.Equal(t, int64((time.Hour+2*time.Minute+3*time.Second+4*time.Nanosecond)/time.Nanosecond), ns)

	loc := time.FixedZone("UTC+2", 2*3600)
	ts := time.Date(2024, 1, 2, 3, 4, 5, 123456789, loc)

	ms, err := parquet.TimeToTIMESTAMP_MILLIS(ts, true)
	require.NoError(t, err)
	require.Equal(t, "2024-01-02T01:04:05.123Z", parquet.TIMESTAMP_MILLISToISO8601(ms, true))
	require.Equal(t, ts.UTC().Truncate(time.Millisecond), parquet.TIMESTAMP_MILLISToTime(ms, true))

	us, err := parquet.TimeToTIMESTAMP_MICROS(ts, true)
	require.NoError(t, err)
	require.Equal(t, "2024-01-02T01:04:05.123456Z", parquet.TIMESTAMP_MICROSToISO8601(us, true))
	require.Equal(t, ts.UTC().Truncate(time.Microsecond), parquet.TIMESTAMP_MICROSToTime(us, true))

	tns, err := parquet.TimeToTIMESTAMP_NANOS(ts, true)
	require.NoError(t, err)
	require.Equal(t, "2024-01-02T01:04:05.123456789Z", parquet.TIMESTAMP_NANOSToISO8601(tns, true))
	require.Equal(t, ts.UTC(), parquet.TIMESTAMP_NANOSToTime(tns, true))

	tMs := parquet.TimeToTIME_MILLIS(ts, true)
	require.Equal(t, "01:04:05.123", parquet.TIME_MILLISToTimeFormat(int32(tMs)))
	tUs := parquet.TimeToTIME_MICROS(ts, true)
	require.Equal(t, "01:04:05.123456", parquet.TIME_MICROSToTimeFormat(tUs))
}
