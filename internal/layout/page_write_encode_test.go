package layout

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// newPageWithEncoding builds a minimal Page with a given physical type and encoding.
func newPageWithEncoding(typ format.Type, enc format.Encoding) *Page {
	page := NewDataPage()
	page.Schema = &format.SchemaElement{Type: &typ, Name: "test_col"}
	page.Info = &schema.Tag{}
	page.Info.Encoding = enc
	return page
}

func TestEncodingValues_RLE_UnsupportedType(t *testing.T) {
	page := newPageWithEncoding(format.Type_FLOAT, format.Encoding_RLE)
	_, err := page.EncodingValues([]any{float32(1.0)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "RLE encoding is not supported")
}

func TestEncodingValues_DeltaBinaryPacked_UnsupportedType(t *testing.T) {
	page := newPageWithEncoding(format.Type_FLOAT, format.Encoding_DELTA_BINARY_PACKED)
	_, err := page.EncodingValues([]any{float32(1.0)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DELTA_BINARY_PACKED")
}

func TestEncodingValues_DeltaByteArray_UnsupportedType(t *testing.T) {
	page := newPageWithEncoding(format.Type_INT32, format.Encoding_DELTA_BYTE_ARRAY)
	_, err := page.EncodingValues([]any{int32(1)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DELTA_BYTE_ARRAY")
}

func TestEncodingValues_DeltaByteArrayByteSlices(t *testing.T) {
	strs := []string{"\x00\xff\x01", "\x00\xff\x01", "\x00\xff\x02", "\x80\x00\x00"}
	for _, typ := range []format.Type{format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY} {
		t.Run(typ.String(), func(t *testing.T) {
			page := newPageWithEncoding(typ, format.Encoding_DELTA_BYTE_ARRAY)
			page.Schema.TypeLength = common.ToPtr(int32(3))
			asString := make([]any, len(strs))
			asBytes := make([]any, len(strs))
			for i, s := range strs {
				asString[i], asBytes[i] = s, []byte(s)
			}
			want, err := page.EncodingValues(asString)
			require.NoError(t, err)
			got, err := page.EncodingValues(asBytes)
			require.NoError(t, err)
			require.Equal(t, want, got)
			for i, s := range strs {
				require.Equal(t, []byte(s), asBytes[i])
			}

			d, err := newValueDecoder(bytes.NewReader(got), format.Encoding_DELTA_BYTE_ARRAY, typ, uint64(len(strs)), 3)
			require.NoError(t, err)
			for _, s := range strs {
				v, err := d.next()
				require.NoError(t, err)
				require.Equal(t, s, v)
			}
		})
	}
}

func TestEncodingValues_DeltaLengthByteArray_UnsupportedType(t *testing.T) {
	page := newPageWithEncoding(format.Type_INT32, format.Encoding_DELTA_LENGTH_BYTE_ARRAY)
	_, err := page.EncodingValues([]any{int32(1)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DELTA_LENGTH_BYTE_ARRAY")
}

func TestEncodingValues_ByteStreamSplit_UnsupportedType(t *testing.T) {
	page := newPageWithEncoding(format.Type_BOOLEAN, format.Encoding_BYTE_STREAM_SPLIT)
	_, err := page.EncodingValues([]any{true})
	require.Error(t, err)
	require.Contains(t, err.Error(), "BYTE_STREAM_SPLIT")
}

func tablePageSlice(tbl *Table) pageSlice {
	if tbl == nil {
		return pageSlice{}
	}
	buf := tableToBuffer(tbl)
	return pageSlice{buf: buf, start: 0, end: buf.Len()}
}

func TestComputeLevelHistograms_NilBuffer(t *testing.T) {
	page := &Page{}
	page.computeLevelHistograms(pageSlice{}) // must not panic
	require.Nil(t, page.DefinitionLevelHistogram)
	require.Nil(t, page.RepetitionLevelHistogram)
}

func TestComputeLevelHistograms_DefinitionLevels(t *testing.T) {
	int32Type := format.Type_INT32
	page := &Page{Schema: &format.SchemaElement{Type: &int32Type}}
	slice := tablePageSlice(&Table{
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		DefinitionLevels:   []int32{0, 1, 1, 0, 1},
		RepetitionLevels:   []int32{0, 0, 0, 0, 0},
		Values:             []any{nil, "a", "b", nil, "c"},
	})
	page.computeLevelHistograms(slice)
	require.Equal(t, []int64{2, 3}, page.DefinitionLevelHistogram)
	require.Nil(t, page.RepetitionLevelHistogram)
}

func TestComputeLevelHistograms_RepetitionLevels(t *testing.T) {
	int32Type := format.Type_INT32
	page := &Page{Schema: &format.SchemaElement{Type: &int32Type}}
	slice := tablePageSlice(&Table{
		MaxDefinitionLevel: 0,
		MaxRepetitionLevel: 1,
		DefinitionLevels:   []int32{0, 0, 0},
		RepetitionLevels:   []int32{0, 1, 0},
		Values:             []any{nil, nil, nil},
	})
	page.computeLevelHistograms(slice)
	require.Nil(t, page.DefinitionLevelHistogram)
	require.Equal(t, []int64{2, 1}, page.RepetitionLevelHistogram)
}

func TestComputeLevelHistograms_ByteArrayUnencodedBytes(t *testing.T) {
	byteArrayType := format.Type_BYTE_ARRAY
	page := &Page{Schema: &format.SchemaElement{Type: &byteArrayType}}
	slice := tablePageSlice(&Table{
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		DefinitionLevels:   []int32{1, 1, 0},
		RepetitionLevels:   []int32{0, 0, 0},
		Values:             []any{"hello", "world", nil},
	})
	page.computeLevelHistograms(slice)
	require.NotNil(t, page.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(10), *page.UnencodedByteArrayDataBytes) // "hello"=5 + "world"=5
}

func TestComputeLevelHistograms_RequiredByteArrayOmittedDL(t *testing.T) {
	byteArrayType := format.Type_BYTE_ARRAY
	buf := NewEmptyTableBuffer()
	buf.Schema = &format.SchemaElement{Type: &byteArrayType}
	buf.MaxDefinitionLevel = 0
	buf.MaxRepetitionLevel = 0
	buf.Append("hello", 0, 0)
	buf.Append("world!", 0, 0)

	page := &Page{Schema: buf.Schema}
	page.computeLevelHistograms(pageSlice{buf: buf, start: 0, end: buf.Len()})
	require.Equal(t, int64(2), page.NumRows)
	require.NotNil(t, page.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(11), *page.UnencodedByteArrayDataBytes)
}

func TestComputeLevelHistograms_ByteArrayBytesValue(t *testing.T) {
	byteArrayType := format.Type_BYTE_ARRAY
	page := &Page{Schema: &format.SchemaElement{Type: &byteArrayType}}
	slice := tablePageSlice(&Table{
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		DefinitionLevels:   []int32{1},
		RepetitionLevels:   []int32{0},
		Values:             []any{[]byte{0xAA, 0xBB, 0xCC}},
	})
	page.computeLevelHistograms(slice)
	require.NotNil(t, page.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(3), *page.UnencodedByteArrayDataBytes)
}

func TestEncodingValues_RLE_IgnoresTagLength(t *testing.T) {
	for _, tc := range []struct {
		typ  format.Type
		vals []any
	}{
		{format.Type_INT32, []any{int32(1), int32(2)}},
		{format.Type_INT64, []any{int64(1), int64(2)}},
		{format.Type_BOOLEAN, []any{true, true, true, true, true, true, true, true, false, true}},
	} {
		for _, length := range []int32{0, 8, -1, 65} {
			page := newPageWithEncoding(tc.typ, format.Encoding_RLE)
			page.Info.Length = length
			buf, err := page.EncodingValues(tc.vals)
			require.NoError(t, err, "%v length=%d", tc.typ, length)
			require.NotEmpty(t, buf, "%v length=%d", tc.typ, length)

			dec, err := newValueDecoder(bytes.NewReader(buf), format.Encoding_RLE, tc.typ, uint64(len(tc.vals)), 0)
			require.NoError(t, err, "%v length=%d", tc.typ, length)
			got := make([]any, len(tc.vals))
			for i := range tc.vals {
				got[i], err = dec.next()
				require.NoError(t, err, "%v length=%d index=%d", tc.typ, length, i)
			}
			require.Equal(t, tc.vals, got, "%v length=%d", tc.typ, length)
		}
	}
}

func TestSetPageStatistics_EncodeError(t *testing.T) {
	int32Type := format.Type_INT32
	page := &Page{
		Schema: &format.SchemaElement{Type: &int32Type},
		MaxVal: "not-an-int32", // type mismatch makes WritePlain fail
	}
	err := page.setPageStatistics(format.NewStatistics())
	require.Error(t, err)
	require.Contains(t, err.Error(), "encode page max statistic")

	page = &Page{
		Schema: &format.SchemaElement{Type: &int32Type},
		MinVal: "not-an-int32",
	}
	err = page.setPageStatistics(format.NewStatistics())
	require.Error(t, err)
	require.Contains(t, err.Error(), "encode page min statistic")
}

// newDataPageAndSlice builds a simple all-present data page and pageSlice for compression tests.
func newDataPageAndSlice(typ format.Type, enc format.Encoding, values []any) (*Page, pageSlice) {
	page := newPageWithEncoding(typ, enc)
	n := len(values)
	tbl := &Table{
		Path:               []string{"test_col"},
		Values:             values,
		DefinitionLevels:   make([]int32, n),
		RepetitionLevels:   make([]int32, n),
		MaxDefinitionLevel: 0,
		MaxRepetitionLevel: 0,
	}
	return page, tablePageSlice(tbl)
}

func TestDataPageCompress_EncodingError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_BYTE_ARRAY, format.Encoding_DELTA_BINARY_PACKED, []any{"a"})
	_, err := page.dataPageCompress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "encode data page values")
}

func TestDataPageCompress_RepetitionLevels(t *testing.T) {
	page := newPageWithEncoding(format.Type_INT32, format.Encoding_PLAIN)
	slice := tablePageSlice(&Table{
		Path:               []string{"test_col"},
		Values:             []any{int32(1), int32(2)},
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 1,
		DefinitionLevels:   []int32{1, 1},
		RepetitionLevels:   []int32{0, 1},
	})

	buf, err := page.dataPageCompress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.NoError(t, err)
	require.NotEmpty(t, buf)
}

func TestDataPageCompress_CompressError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_INT32, format.Encoding_PLAIN, []any{int32(1)})
	_, err := page.dataPageCompress(slice, slice.len(), format.CompressionCodec(9999), nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "compress data page")
}

func TestDataPageCompress_StatisticsError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_INT32, format.Encoding_PLAIN, []any{int32(1)})
	page.MaxVal = "bad" // encoding of values succeeds, but stats encoding fails
	_, err := page.dataPageCompress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "set page statistics")
}

func TestDataPageV2Compress_EncodingError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_BYTE_ARRAY, format.Encoding_DELTA_BINARY_PACKED, []any{"a"})
	_, _, _, err := page.dataPageV2Compress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "encode v2 page values")
}

func TestDataPageV2Compress_CompressError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_INT32, format.Encoding_PLAIN, []any{int32(1)})
	_, _, _, err := page.dataPageV2Compress(slice, slice.len(), format.CompressionCodec(9999), nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "compress v2 page")
}

func TestDataPageV2Compress_StatisticsError(t *testing.T) {
	page, slice := newDataPageAndSlice(format.Type_INT32, format.Encoding_PLAIN, []any{int32(1)})
	page.MaxVal = "bad"
	_, _, _, err := page.dataPageV2Compress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "set v2 page statistics")
}

func TestDataPageV2Compress_RepetitionLevels(t *testing.T) {
	page := newPageWithEncoding(format.Type_INT32, format.Encoding_PLAIN)
	slice := tablePageSlice(&Table{
		Path:               []string{"test_col"},
		Values:             []any{int32(1), int32(2)},
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 1,
		DefinitionLevels:   []int32{1, 1},
		RepetitionLevels:   []int32{0, 1},
	})

	rBuf, dBuf, vBuf, err := page.dataPageV2Compress(slice, slice.len(), format.CompressionCodec_UNCOMPRESSED, nil)
	require.NoError(t, err)
	require.NotEmpty(t, rBuf)
	require.NotEmpty(t, dBuf)
	require.NotEmpty(t, vBuf)
	require.Equal(t, int32(1), page.Header.DataPageHeaderV2.NumRows) // one row at rep level 0
}

func TestSetPageStatistics_NilMinMax(t *testing.T) {
	int32Type := format.Type_INT32
	page := &Page{Schema: &format.SchemaElement{Type: &int32Type}}
	stats := format.NewStatistics()
	err := page.setPageStatistics(stats)
	require.NoError(t, err)
	require.Nil(t, stats.Min)
	require.Nil(t, stats.Max)
}

func TestSetPageStatistics_WithMinMax(t *testing.T) {
	int32Type := format.Type_INT32
	page := &Page{
		Schema: &format.SchemaElement{Type: &int32Type},
		MinVal: int32(1),
		MaxVal: int32(99),
	}
	stats := format.NewStatistics()
	err := page.setPageStatistics(stats)
	require.NoError(t, err)
	require.NotNil(t, stats.Min)
	require.NotNil(t, stats.Max)
}

func TestSetPageStatistics_ByteArrayStripsLengthPrefix(t *testing.T) {
	byteArrayType := format.Type_BYTE_ARRAY
	page := &Page{
		Schema: &format.SchemaElement{Type: &byteArrayType},
		MinVal: "abc",
		MaxVal: "xyz",
	}
	stats := format.NewStatistics()
	err := page.setPageStatistics(stats)
	require.NoError(t, err)
	// BYTE_ARRAY: WritePlain adds 4-byte length prefix, setPageStatistics strips it
	require.Equal(t, []byte("abc"), stats.MinValue)
	require.Equal(t, []byte("xyz"), stats.MaxValue)
}

// TestComputeLevelHistograms_OmitStats pins that omitstats skips only the byte-array walk, as the
// offset index and null-page detection need the rest.
func TestComputeLevelHistograms_OmitStats(t *testing.T) {
	byteArrayType := format.Type_BYTE_ARRAY
	slice := tablePageSlice(&Table{
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		DefinitionLevels:   []int32{1, 1, 0},
		RepetitionLevels:   []int32{0, 0, 0},
		Values:             []any{"ab", "cde", nil},
	})
	newPage := func(omitStats bool) *Page {
		info := &schema.Tag{}
		info.OmitStats = omitStats
		return &Page{
			Schema: &format.SchemaElement{Type: &byteArrayType},
			Info:   info,
		}
	}

	measured := newPage(false)
	measured.computeLevelHistograms(slice)
	require.NotNil(t, measured.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(5), *measured.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(3), measured.NumRows)
	require.Equal(t, []int64{1, 2}, measured.DefinitionLevelHistogram)

	omitted := newPage(true)
	omitted.computeLevelHistograms(slice)
	require.Nil(t, omitted.UnencodedByteArrayDataBytes)
	require.Equal(t, int64(3), omitted.NumRows, "the offset index counts rows either way")
	require.Equal(t, []int64{1, 2}, omitted.DefinitionLevelHistogram, "all-null detection reads this")
}
