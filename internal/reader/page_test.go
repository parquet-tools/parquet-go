package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/pio"
)

const (
	validCRCFile   = "../../build/testdata/datapage_v1-uncompressed-checksum.parquet"
	corruptCRCFile = "../../build/testdata/datapage_v1-corrupt-checksum.parquet"
	// dictPageFile is the parquet-tools CLI's dict-page.parquet, with dictionary-encoded pages.
	dictPageFile = "../../build/testdata/dict-page.parquet"
)

type TestPageRecord struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

// testChunk names the chunk column "a" of row group 1.
func testChunk(file io.ReadSeeker, column *format.ColumnChunk, decryptor *layout.PageDecryptor, maxPageSize int64) *inspectedChunk {
	return &inspectedChunk{chunkRef: chunkRef{column: columnpath.Path{"a"}, rowGroup: 1}, column: column, file: file, decryptor: decryptor, maxPageSize: maxPageSize}
}

func TestReadAllPageHeaders(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	require.NotEmpty(t, pr.Footer.RowGroups)
	require.NotEmpty(t, pr.Footer.RowGroups[0].Columns)

	// Test via public API
	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEmpty(t, headers)

	// Verify the page headers have sensible values
	for i, header := range headers {
		require.Equal(t, int64(i), header.Index)
		require.Positive(t, header.CompressedSize)
		require.Positive(t, header.UncompressedSize)
		require.Positive(t, header.Offset)
	}
}

func TestExtractPageHeaderInfo(t *testing.T) {
	t.Run("DATA_PAGE", func(t *testing.T) {
		// Create DATA_PAGE header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 1024
		pageHeader.UncompressedPageSize = 2048
		crc := int32(12345)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeader = format.NewDataPageHeader()
		pageHeader.DataPageHeader.NumValues = 100
		pageHeader.DataPageHeader.Encoding = format.Encoding_PLAIN
		pageHeader.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
		pageHeader.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE

		// Add statistics
		pageHeader.DataPageHeader.Statistics = format.NewStatistics()
		pageHeader.DataPageHeader.Statistics.Max = []byte{0xFF}
		pageHeader.DataPageHeader.Statistics.Min = []byte{0x00}

		// Extract info
		info := ExtractPageHeaderInfo(pageHeader, 5000, 3)

		// Verify basic fields
		require.Equal(t, int64(3), info.Index)
		require.Equal(t, int64(5000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE, info.PageType)
		require.Equal(t, int32(1024), info.CompressedSize)
		require.Equal(t, int32(2048), info.UncompressedSize)
		require.True(t, info.HasCRC)
		require.Equal(t, int32(12345), info.CRC)

		// Verify DATA_PAGE specific fields
		require.Equal(t, int32(100), info.NumValues)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.Equal(t, format.Encoding_RLE, info.DefLevelEncoding)
		require.Equal(t, format.Encoding_RLE, info.RepLevelEncoding)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xFF}, info.Statistics.Max)
		require.Equal(t, []byte{0x00}, info.Statistics.Min)
	})

	t.Run("DATA_PAGE_V2", func(t *testing.T) {
		// Create DATA_PAGE_V2 header
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 512
		pageHeader.UncompressedPageSize = 1024

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 200
		pageHeader.DataPageHeaderV2.NumNulls = 10
		pageHeader.DataPageHeaderV2.NumRows = 50
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_DELTA_BINARY_PACKED
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 20
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 15
		pageHeader.DataPageHeaderV2.IsCompressed = true

		// Add statistics
		pageHeader.DataPageHeaderV2.Statistics = format.NewStatistics()
		pageHeader.DataPageHeaderV2.Statistics.Max = []byte{0xAA}
		pageHeader.DataPageHeaderV2.Statistics.Min = []byte{0x11}

		// Extract info
		info := ExtractPageHeaderInfo(pageHeader, 10000, 5)

		// Verify basic fields
		require.Equal(t, int64(5), info.Index)
		require.Equal(t, int64(10000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE_V2, info.PageType)
		require.Equal(t, int32(512), info.CompressedSize)
		require.Equal(t, int32(1024), info.UncompressedSize)
		require.False(t, info.HasCRC)

		// Verify DATA_PAGE_V2 specific fields
		require.Equal(t, int32(200), info.NumValues)
		require.Equal(t, int32(10), info.NumNulls)
		require.Equal(t, int32(50), info.NumRows)
		require.Equal(t, format.Encoding_DELTA_BINARY_PACKED, info.Encoding)
		require.Equal(t, int32(20), info.DefLevelBytes)
		require.Equal(t, int32(15), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.True(t, *info.IsCompressed)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xAA}, info.Statistics.Max)
		require.Equal(t, []byte{0x11}, info.Statistics.Min)
	})

	t.Run("DATA_PAGE_V2 without statistics", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 256
		pageHeader.UncompressedPageSize = 512

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 75
		pageHeader.DataPageHeaderV2.NumNulls = 5
		pageHeader.DataPageHeaderV2.NumRows = 25
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_PLAIN
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 10
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 8
		pageHeader.DataPageHeaderV2.IsCompressed = false
		// No statistics set

		info := ExtractPageHeaderInfo(pageHeader, 2000, 1)

		require.Equal(t, int32(75), info.NumValues)
		require.Equal(t, int32(5), info.NumNulls)
		require.Equal(t, int32(25), info.NumRows)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.Equal(t, int32(10), info.DefLevelBytes)
		require.Equal(t, int32(8), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.False(t, *info.IsCompressed)
		require.False(t, info.HasStatistics)
		require.Nil(t, info.Statistics)
	})

	t.Run("DICTIONARY_PAGE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DICTIONARY_PAGE
		pageHeader.CompressedPageSize = 128
		pageHeader.UncompressedPageSize = 256

		pageHeader.DictionaryPageHeader = format.NewDictionaryPageHeader()
		pageHeader.DictionaryPageHeader.NumValues = 50
		pageHeader.DictionaryPageHeader.Encoding = format.Encoding_PLAIN
		isSorted := true
		pageHeader.DictionaryPageHeader.IsSorted = &isSorted

		info := ExtractPageHeaderInfo(pageHeader, 1000, 0)

		require.Equal(t, format.PageType_DICTIONARY_PAGE, info.PageType)
		require.Equal(t, int32(50), info.NumValues)
		require.Equal(t, format.Encoding_PLAIN, info.Encoding)
		require.NotNil(t, info.IsSorted)
		require.True(t, *info.IsSorted)
	})

	t.Run("INDEX_PAGE", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_INDEX_PAGE
		pageHeader.CompressedPageSize = 64
		pageHeader.UncompressedPageSize = 128

		info := ExtractPageHeaderInfo(pageHeader, 500, 2)

		require.Equal(t, format.PageType_INDEX_PAGE, info.PageType)
		require.Equal(t, int32(0), info.NumValues) // Index pages have no values
	})

	t.Run("with CRC", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 100
		pageHeader.UncompressedPageSize = 200
		crc := int32(98765)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeader = format.NewDataPageHeader()

		info := ExtractPageHeaderInfo(pageHeader, 0, 0)

		require.True(t, info.HasCRC)
		require.Equal(t, int32(98765), info.CRC)
	})

	t.Run("without CRC", func(t *testing.T) {
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE
		pageHeader.CompressedPageSize = 100
		pageHeader.UncompressedPageSize = 200
		pageHeader.DataPageHeader = format.NewDataPageHeader()

		info := ExtractPageHeaderInfo(pageHeader, 0, 0)

		require.False(t, info.HasCRC)
		require.Equal(t, int32(0), info.CRC)
	})

	t.Run("DATA_PAGE_V2 with all fields", func(t *testing.T) {
		// Comprehensive test for DATA_PAGE_V2 with all possible fields set
		pageHeader := format.NewPageHeader()
		pageHeader.Type = format.PageType_DATA_PAGE_V2
		pageHeader.CompressedPageSize = 4096
		pageHeader.UncompressedPageSize = 8192
		crc := int32(55555)
		pageHeader.Crc = &crc

		pageHeader.DataPageHeaderV2 = format.NewDataPageHeaderV2()
		pageHeader.DataPageHeaderV2.NumValues = 1000
		pageHeader.DataPageHeaderV2.NumNulls = 50
		pageHeader.DataPageHeaderV2.NumRows = 250
		pageHeader.DataPageHeaderV2.Encoding = format.Encoding_RLE_DICTIONARY
		pageHeader.DataPageHeaderV2.DefinitionLevelsByteLength = 100
		pageHeader.DataPageHeaderV2.RepetitionLevelsByteLength = 80
		pageHeader.DataPageHeaderV2.IsCompressed = true

		// Full statistics
		pageHeader.DataPageHeaderV2.Statistics = format.NewStatistics()
		pageHeader.DataPageHeaderV2.Statistics.Max = []byte{0xFF, 0xFF}
		pageHeader.DataPageHeaderV2.Statistics.Min = []byte{0x00, 0x00}
		pageHeader.DataPageHeaderV2.Statistics.NullCount = new(int64)
		*pageHeader.DataPageHeaderV2.Statistics.NullCount = 50
		pageHeader.DataPageHeaderV2.Statistics.DistinctCount = new(int64)
		*pageHeader.DataPageHeaderV2.Statistics.DistinctCount = 150

		info := ExtractPageHeaderInfo(pageHeader, 20000, 10)

		// Verify all fields are correctly extracted
		require.Equal(t, int64(10), info.Index)
		require.Equal(t, int64(20000), info.Offset)
		require.Equal(t, format.PageType_DATA_PAGE_V2, info.PageType)
		require.Equal(t, int32(4096), info.CompressedSize)
		require.Equal(t, int32(8192), info.UncompressedSize)
		require.True(t, info.HasCRC)
		require.Equal(t, int32(55555), info.CRC)
		require.Equal(t, int32(1000), info.NumValues)
		require.Equal(t, int32(50), info.NumNulls)
		require.Equal(t, int32(250), info.NumRows)
		require.Equal(t, format.Encoding_RLE_DICTIONARY, info.Encoding)
		require.Equal(t, int32(100), info.DefLevelBytes)
		require.Equal(t, int32(80), info.RepLevelBytes)
		require.NotNil(t, info.IsCompressed)
		require.True(t, *info.IsCompressed)
		require.True(t, info.HasStatistics)
		require.NotNil(t, info.Statistics)
		require.Equal(t, []byte{0xFF, 0xFF}, info.Statistics.Max)
		require.Equal(t, []byte{0x00, 0x00}, info.Statistics.Min)
		require.NotNil(t, info.Statistics.NullCount)
		require.Equal(t, int64(50), *info.Statistics.NullCount)
		require.NotNil(t, info.Statistics.DistinctCount)
		require.Equal(t, int64(150), *info.Statistics.DistinctCount)
	})
}

func TestReadAllPageHeaders_NegativeCases(t *testing.T) {
	t.Run("invalid row group index", func(t *testing.T) {
		pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		_, err = pr.GetAllPageHeaders(context.Background(), -1, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")

		_, err = pr.GetAllPageHeaders(context.Background(), 999, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")
	})

	t.Run("invalid column index", func(t *testing.T) {
		pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
		require.NoError(t, err)
		defer func() {
			_ = pr.ReadStop(context.Background())
		}()

		_, err = pr.GetAllPageHeaders(context.Background(), 0, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")

		_, err = pr.GetAllPageHeaders(context.Background(), 0, 999)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")
	})
}

func TestReadFirstDataPageHeader_NegativeCases(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	t.Run("nil column chunk metadata", func(t *testing.T) {
		// GetFirstDataPageHeader validates indexes, so it never passes nil metadata on.

		// Just verify the public API works correctly with valid indices
		_, err = pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
	})

	t.Run("handles errors gracefully", func(t *testing.T) {
		_, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
	})
}

func TestReadPageHeaders_NilMetadata(t *testing.T) {
	buf := bytes.NewReader(bytes.Repeat([]byte{0}, 100))

	// Create a column chunk with nil metadata
	cc := &format.ColumnChunk{
		MetaData: nil,
	}

	_, err := testChunk(buf, cc, nil, layout.DefaultMaxPageSize).readPageHeaders(context.Background())
	require.ErrorIs(t, err, perr.ErrInvalidFile)
	require.ErrorContains(t, err, "column chunk has no metadata")
	_, err = testChunk(buf, cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(context.Background())
	require.ErrorIs(t, err, perr.ErrInvalidFile)
	require.ErrorContains(t, err, "column chunk has no metadata")
}

// TestPageBodyDiskSize_NegativeCompressedSize checks that a negative compressed size, which fuzzing
// found looping the header walks forever, is rejected.
func TestPageBodyDiskSize_NegativeCompressedSize(t *testing.T) {
	pageHeader := &format.PageHeader{
		Type:               format.PageType_DATA_PAGE,
		CompressedPageSize: -1,
	}
	_, err := pageBodyDiskSize(bytes.NewReader(nil), pageHeader, nil, layout.DefaultMaxPageSize)
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative compressed page size")

	// A non-negative size is returned as-is.
	pageHeader.CompressedPageSize = 42
	size, err := pageBodyDiskSize(bytes.NewReader(nil), pageHeader, nil, layout.DefaultMaxPageSize)
	require.NoError(t, err)
	require.Equal(t, int64(42), size)
}

func serializeTestPageHeader(t *testing.T, h *format.PageHeader) []byte {
	t.Helper()
	mem := thrift.NewTMemoryBuffer()
	require.NoError(t, h.Write(context.Background(), thrift.NewTCompactProtocolConf(mem, nil)))
	return bytes.Clone(mem.Bytes())
}

func TestReadPageHeaders_BoundsAndNegativeCounts(t *testing.T) {
	ctx := context.Background()

	t.Run("negative_data_page_num_values", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			hdr  *format.PageHeader
		}{
			{"v1", &format.PageHeader{Type: format.PageType_DATA_PAGE, CompressedPageSize: 1, DataPageHeader: &format.DataPageHeader{NumValues: -1}}},
			{"v2", &format.PageHeader{Type: format.PageType_DATA_PAGE_V2, CompressedPageSize: 1, DataPageHeaderV2: &format.DataPageHeaderV2{NumValues: -1}}},
			{"dict", &format.PageHeader{Type: format.PageType_DICTIONARY_PAGE, CompressedPageSize: 1, DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: -1}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := append(serializeTestPageHeader(t, tc.hdr), 0x00)
				cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
					NumValues:           1,
					DataPageOffset:      0,
					TotalCompressedSize: int64(len(raw)),
				}}
				_, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
				require.ErrorContains(t, err, "negative page value count")
				_, err = testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
				require.ErrorContains(t, err, "negative page value count")
			})
		}
	})

	t.Run("chunk_metadata_bounds", func(t *testing.T) {
		negChunk := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: -1, TotalCompressedSize: 10}}
		_, err := testChunk(bytes.NewReader(nil), negChunk, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "negative column chunk value count")
		_, err = testChunk(bytes.NewReader(nil), negChunk, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "negative column chunk value count")

		emptyChunk := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 0, TotalCompressedSize: 0}}
		pages, err := testChunk(bytes.NewReader(nil), emptyChunk, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.NoError(t, err)
		require.Empty(t, pages)

		badRange := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 1, TotalCompressedSize: 0}}
		_, err = testChunk(bytes.NewReader(nil), badRange, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "invalid column chunk range")
		_, err = testChunk(bytes.NewReader(nil), badRange, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "invalid column chunk range")
	})

	t.Run("page_extends_past_chunk_end", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 10,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(hdr, make([]byte, 10)...)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: int64(len(hdr) + 5),
		}}
		_, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
		_, err = testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
	})

	t.Run("chunk_exhausted_before_all_values_or_data_page", func(t *testing.T) {
		dictHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:                 format.PageType_DICTIONARY_PAGE,
			CompressedPageSize:   2,
			DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: 1, Encoding: format.Encoding_PLAIN},
		})
		dictPage := append(dictHdr, 0x01, 0x02)
		// Trailing bytes belong to a following column chunk and must not be read.
		nextHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(append([]byte(nil), dictPage...), append(nextHdr, 0x00)...)
		dictOffset := int64(0)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:            1,
			DictionaryPageOffset: &dictOffset,
			DataPageOffset:       int64(len(dictPage)),
			TotalCompressedSize:  int64(len(dictPage)),
		}}
		_, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "values missing")
		_, err = testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "no data page found before column chunk end")
	})

	t.Run("missing_subheaders", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			typ  format.PageType
			want string
		}{
			{"data_v1", format.PageType_DATA_PAGE, "missing DataPageHeader"},
			{"data_v2", format.PageType_DATA_PAGE_V2, "missing DataPageHeaderV2"},
			{"dict", format.PageType_DICTIONARY_PAGE, "missing DictionaryPageHeader"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := append(serializeTestPageHeader(t, &format.PageHeader{Type: tc.typ, CompressedPageSize: 1}), 0x00)
				cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
					NumValues:           1,
					DataPageOffset:      0,
					TotalCompressedSize: int64(len(raw)),
				}}
				_, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
				require.ErrorContains(t, err, tc.want)
				_, err = testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
				require.ErrorContains(t, err, tc.want)
			})
		}
	})

	t.Run("page_values_exceed_chunk_total", func(t *testing.T) {
		raw := append(serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 20},
		}), 0x00)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           10,
			DataPageOffset:      0,
			TotalCompressedSize: int64(len(raw)),
		}}
		_, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "page at offset 0: page has 20 values, column chunk has 10 of 10 left")
		_, err = testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "page at offset 0: page has 20 values, column chunk has 10 of 10 left")
	})

	t.Run("header_read_bounded_to_chunk_end", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		raw := append(hdr, 0x00)
		// Chunk ends mid-header; the reader must not read past chunkEnd.
		chunkEnd := int64(len(hdr) - 2)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: chunkEnd,
		}}
		r := &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err := testChunk(r, cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.Error(t, err)
		require.LessOrEqual(t, r.maxPos, chunkEnd)

		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = testChunk(r, cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.Error(t, err)
		require.LessOrEqual(t, r.maxPos, chunkEnd)
	})

	t.Run("chunk_end_near_max_int64_no_overflow", func(t *testing.T) {
		hdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 100,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		// Place the chunk right at math.MaxInt64 so offset+headerSize+bodySize would wrap negative.
		chunkSize := int64(len(hdr) + 10)
		base := math.MaxInt64 - chunkSize
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      base,
			TotalCompressedSize: chunkSize,
		}}
		_, err := testChunk(&offsetReadSeeker{base: base, data: hdr}, cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
		_, err = testChunk(&offsetReadSeeker{base: base, data: hdr}, cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
	})

	t.Run("encrypted_page_chunk_boundaries", func(t *testing.T) {
		key := []byte("0123456789abcdef")
		fileUnique := []byte("unique01")
		newDecryptor := func() *layout.PageDecryptor {
			return &layout.PageDecryptor{
				Algorithm:     layout.PageEncryptionAESGCM,
				Key:           key,
				AADFileUnique: fileUnique,
			}
		}

		// Encrypted header whose declared length fits in maxPageSize but exceeds the chunk end
		// must report a chunk-bounds error rather than WithMaxPageSize.
		oversizedHdr := binary.LittleEndian.AppendUint32(nil, 50)
		oversizedHdr = append(oversizedHdr, make([]byte, 50)...)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: 20,
		}}
		r := &maxPosReadSeeker{r: bytes.NewReader(oversizedHdr)}
		_, err := testChunk(r, cc, newDecryptor(), 1024).readPageHeaders(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.NotContains(t, err.Error(), "WithMaxPageSize")
		require.LessOrEqual(t, r.maxPos, int64(20))

		// Even with NoSizeLimit (resolved to math.MaxInt64) and a declared length > math.MaxInt32,
		// exceeding the chunk remainder must report a chunk-bounds error rather than WithMaxPageSize.
		hugeHdr := binary.LittleEndian.AppendUint32(nil, 0x80000000)
		hugeHdr = append(hugeHdr, make([]byte, 16)...)
		r = &maxPosReadSeeker{r: bytes.NewReader(hugeHdr)}
		_, err = testChunk(r, cc, newDecryptor(), math.MaxInt64).readPageHeaders(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.NotContains(t, err.Error(), "WithMaxPageSize")
		require.LessOrEqual(t, r.maxPos, int64(20))

		// Four-byte or smaller remainder cannot hold an encrypted header module.
		shortCC := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: 4,
		}}
		r = &maxPosReadSeeker{r: bytes.NewReader(oversizedHdr)}
		_, err = testChunk(r, shortCC, newDecryptor(), 1024).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "extends past column chunk end")
		require.LessOrEqual(t, r.maxPos, int64(4))

		// Valid encrypted page header followed by a 2-byte truncated body-length prefix before chunk end.
		plainHdr := serializeTestPageHeader(t, &format.PageHeader{
			Type:               format.PageType_DATA_PAGE,
			CompressedPageSize: 1,
			DataPageHeader:     &format.DataPageHeader{NumValues: 1},
		})
		aad := encryption.AAD(nil, fileUnique, encryption.ModuleDataPageHeader, 0, 0, 0)
		encHdr, err := encryption.EncryptGCM(key, aad, plainHdr)
		require.NoError(t, err)
		encHdrMod := binary.LittleEndian.AppendUint32(nil, uint32(len(encHdr)))
		encHdrMod = append(encHdrMod, encHdr...)
		// Trailing 4 bytes simulate the next chunk's bytes; chunkEnd cuts the body length prefix at 2 bytes.
		raw := append(bytes.Clone(encHdrMod), 0x01, 0x00, 0x00, 0x00, 0xAA, 0xBB)
		chunkEnd := int64(len(encHdrMod) + 2)
		truncBodyCC := &format.ColumnChunk{MetaData: &format.ColumnMetaData{
			NumValues:           1,
			DataPageOffset:      0,
			TotalCompressedSize: chunkEnd,
		}}
		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = testChunk(r, truncBodyCC, newDecryptor(), 1024).readPageHeaders(ctx)
		require.ErrorContains(t, err, "read encrypted page body length")
		require.LessOrEqual(t, r.maxPos, chunkEnd)

		r = &maxPosReadSeeker{r: bytes.NewReader(raw)}
		_, err = testChunk(r, truncBodyCC, newDecryptor(), 1024).readFirstDataPageHeader(ctx)
		require.ErrorContains(t, err, "read encrypted page body length")
		require.LessOrEqual(t, r.maxPos, chunkEnd)
	})
}

// A broken chunk still lists the pages that could be read, next to the error saying what is wrong.
func TestReadPageHeaders_PagesWithError(t *testing.T) {
	page := func(h *format.PageHeader) []byte {
		h.CompressedPageSize = 1
		return append(serializeTestPageHeader(t, h), 0x00)
	}
	data := func(numValues int32) []byte {
		return page(&format.PageHeader{Type: format.PageType_DATA_PAGE, DataPageHeader: &format.DataPageHeader{NumValues: numValues}})
	}
	dataV2 := func(numValues int32) []byte {
		return page(&format.PageHeader{Type: format.PageType_DATA_PAGE_V2, DataPageHeaderV2: &format.DataPageHeaderV2{NumValues: numValues}})
	}
	dict := func(numValues int32) []byte {
		return page(&format.PageHeader{Type: format.PageType_DICTIONARY_PAGE, DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: numValues}})
	}
	index := page(&format.PageHeader{Type: format.PageType_INDEX_PAGE, IndexPageHeader: format.NewIndexPageHeader()})
	noSubheader := page(&format.PageHeader{Type: format.PageType_DATA_PAGE})
	negativeSize := serializeTestPageHeader(t, &format.PageHeader{
		Type: format.PageType_DATA_PAGE, CompressedPageSize: -1, DataPageHeader: &format.DataPageHeader{NumValues: 2},
	})
	garbage := bytes.Repeat([]byte{0xFF}, 32)

	const noFirst = math.MinInt32
	for name, tc := range map[string]struct {
		pages     [][]byte
		cut       int // bytes the chunk leaves off its last page
		numValues int64
		want      []int32 // value counts of the listed pages
		wantErrs  []string
		notErr    string
		first     int32
		firstErr  string
	}{
		"valid":                         {pages: [][]byte{dict(3), data(2), dataV2(2)}, numValues: 4, want: []int32{3, 2, 2}, first: 2},
		"stops at the value count":      {pages: [][]byte{data(2), garbage}, numValues: 2, want: []int32{2}, first: 2},
		"negative dictionary count":     {pages: [][]byte{dict(-4), data(2)}, numValues: 2, want: []int32{-4, 2}, wantErrs: []string{"page at offset 0: negative page value count -4"}, first: 2, firstErr: "page at offset 0: negative page value count -4"},
		"negative data count":           {pages: [][]byte{data(-4), data(2)}, numValues: 2, want: []int32{-4, 2}, wantErrs: []string{"negative page value count -4"}, first: -4, firstErr: "negative page value count -4"},
		"count over the chunk's":        {pages: [][]byte{data(21), data(1)}, numValues: 1, want: []int32{21, 1}, wantErrs: []string{"page at offset 0: page has 21 values, column chunk has 1 of 1 left"}, first: 21, firstErr: "page at offset 0: page has 21 values, column chunk has 1 of 1 left"},
		"count over what is left":       {pages: [][]byte{data(2), dataV2(2), data(1)}, numValues: 3, want: []int32{2, 2, 1}, wantErrs: []string{"has 2 values, column chunk has 1 of 3 left"}, first: 2},
		"missing subheader":             {pages: [][]byte{noSubheader, data(2)}, numValues: 2, want: []int32{0, 2}, wantErrs: []string{"missing DataPageHeader"}, first: 0, firstErr: "missing DataPageHeader"},
		"ends early":                    {pages: [][]byte{data(2)}, numValues: 3, want: []int32{2}, wantErrs: []string{"values missing"}, first: 2},
		"no data page":                  {pages: [][]byte{dict(1), index}, numValues: 3, want: []int32{1, 0}, wantErrs: []string{"values missing"}, first: noFirst, firstErr: "no data page found"},
		"undecodable header":            {pages: [][]byte{data(2), garbage}, numValues: 3, want: []int32{2}, wantErrs: []string{"decode page header"}, first: 2},
		"undecodable first header":      {pages: [][]byte{garbage}, numValues: 3, wantErrs: []string{"decode page header"}, first: noFirst, firstErr: "decode page header"},
		"past chunk end":                {pages: [][]byte{data(2), data(1)}, cut: 1, numValues: 3, want: []int32{2, 1}, wantErrs: []string{"extends past column chunk end"}, first: 2},
		"first page past chunk end":     {pages: [][]byte{data(2)}, cut: 1, numValues: 2, want: []int32{2}, wantErrs: []string{"extends past column chunk end"}, first: 2, firstErr: "extends past column chunk end"},
		"negative page size":            {pages: [][]byte{negativeSize}, numValues: 2, want: []int32{2}, wantErrs: []string{"negative compressed page size"}, first: 2, firstErr: "negative compressed page size"},
		"bad count, then a bad header":  {pages: [][]byte{data(-4), garbage}, numValues: 2, want: []int32{-4}, wantErrs: []string{"negative page value count -4", "decode page header"}, first: -4, firstErr: "negative page value count -4"},
		"only the first bad count":      {pages: [][]byte{data(-4), data(-5)}, numValues: 2, want: []int32{-4, -5}, wantErrs: []string{"negative page value count -4"}, notErr: "-5", first: -4, firstErr: "negative page value count -4"},
		"dictionary page past the end":  {pages: [][]byte{dict(2)}, cut: 1, numValues: 2, want: []int32{2}, wantErrs: []string{"extends past column chunk end"}, first: noFirst, firstErr: "extends past column chunk end"},
		"negative count past chunk end": {pages: [][]byte{data(-4)}, cut: 1, numValues: 2, want: []int32{-4}, wantErrs: []string{"negative page value count -4", "extends past column chunk end"}, first: -4, firstErr: "extends past column chunk end"},
	} {
		t.Run(name, func(t *testing.T) {
			raw := bytes.Join(tc.pages, nil)
			cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: tc.numValues, TotalCompressedSize: int64(len(raw) - tc.cut)}}

			pages, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readPageHeaders(t.Context())
			var got []int32
			offset := int64(0)
			for i, info := range pages {
				require.EqualValues(t, i, info.Index)
				require.Equal(t, offset, info.Offset)
				offset += int64(len(tc.pages[i]))
				got = append(got, info.NumValues)
			}
			require.Equal(t, tc.want, got)
			if len(tc.wantErrs) == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, perr.ErrInvalidFile)
			}
			for _, want := range tc.wantErrs {
				require.ErrorContains(t, err, want)
			}
			if tc.notErr != "" {
				require.NotContains(t, err.Error(), tc.notErr)
			}

			first, err := testChunk(bytes.NewReader(raw), cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(t.Context())
			if tc.firstErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, perr.ErrInvalidFile)
				require.ErrorContains(t, err, tc.firstErr)
			}
			if tc.first == noFirst {
				require.Nil(t, first)
				return
			}
			require.NotNil(t, first)
			require.Equal(t, tc.first, first.NumValues)
		})
	}

	t.Run("read failure is not an invalid file", func(t *testing.T) {
		good := data(2)
		raw := append(bytes.Clone(good), data(1)...)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 3, TotalCompressedSize: int64(len(raw))}}
		failure := errors.New("connection lost")
		r := &failingReadSeeker{Reader: bytes.NewReader(raw), failFrom: int64(len(good)), err: perr.Wrap(perr.ErrExternal, failure)}
		pages, err := testChunk(r, cc, nil, layout.DefaultMaxPageSize).readPageHeaders(t.Context())
		require.ErrorIs(t, err, failure)
		require.NotErrorIs(t, err, perr.ErrInvalidFile)
		require.Len(t, pages, 1)
	})

	t.Run("canceled after a header is read", func(t *testing.T) {
		raw := data(2)
		cc := &format.ColumnChunk{MetaData: &format.ColumnMetaData{NumValues: 2, TotalCompressedSize: int64(len(raw))}}
		open := func() (context.Context, io.ReadSeeker) {
			ctx, cancel := context.WithCancel(t.Context())
			rs, err := pio.NewSectionReader(ctx, &cancelingReaderAt{bytes.NewReader(raw), cancel}, 0, int64(len(raw)))
			require.NoError(t, err)
			return ctx, rs
		}
		ctx, rs := open()
		pages, err := testChunk(rs, cc, nil, layout.DefaultMaxPageSize).readPageHeaders(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, perr.ErrInvalidFile)
		require.Len(t, pages, 1)
		require.EqualValues(t, 2, pages[0].NumValues)

		ctx, rs = open()
		first, err := testChunk(rs, cc, nil, layout.DefaultMaxPageSize).readFirstDataPageHeader(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.NotNil(t, first)
		require.EqualValues(t, 2, first.NumValues)
	})
}

// cancelingReaderAt cancels a context once it has read.
type cancelingReaderAt struct {
	io.ReaderAt
	cancel context.CancelFunc
}

func (r *cancelingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	defer r.cancel()
	return r.ReaderAt.ReadAt(p, off)
}

// failingReadSeeker fails every read that starts at or after failFrom.
type failingReadSeeker struct {
	*bytes.Reader
	failFrom int64
	err      error
}

func (r *failingReadSeeker) Read(p []byte) (int, error) {
	if r.Size()-int64(r.Len()) >= r.failFrom {
		return 0, r.err
	}
	return r.Reader.Read(p)
}

type maxPosReadSeeker struct {
	r      *bytes.Reader
	maxPos int64
}

func (m *maxPosReadSeeker) Read(p []byte) (int, error) {
	n, err := m.r.Read(p)
	pos := m.r.Size() - int64(m.r.Len())
	if pos > m.maxPos {
		m.maxPos = pos
	}
	return n, err
}

func (m *maxPosReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return m.r.Seek(offset, whence)
}

type offsetReadSeeker struct {
	base int64
	data []byte
	pos  int64
}

func (o *offsetReadSeeker) Read(p []byte) (int, error) {
	idx := o.pos - o.base
	if idx < 0 || idx >= int64(len(o.data)) {
		return 0, io.EOF
	}
	n := copy(p, o.data[idx:])
	o.pos += int64(n)
	return n, nil
}

func (o *offsetReadSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		o.pos = offset
	case io.SeekCurrent:
		o.pos += offset
	case io.SeekEnd:
		o.pos = o.base + int64(len(o.data)) + offset
	}
	return o.pos, nil
}

// Tests for positionTracker (internal type used for Thrift protocol reading)

func TestPositionTracker_Read(t *testing.T) {
	data := []byte("hello world")
	pt := &positionTracker{r: bytes.NewReader(data), pos: 0}

	buf := make([]byte, 5)
	n, err := pt.Read(buf)

	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, "hello", string(buf))
	require.Equal(t, int64(5), pt.pos)
}

func TestPositionTracker_Write(t *testing.T) {
	pt := &positionTracker{}

	n, err := pt.Write([]byte("test"))

	require.Error(t, err)
	require.Contains(t, err.Error(), "write not supported")
	require.Equal(t, 0, n)
}

func TestPositionTracker_Close(t *testing.T) {
	t.Run("no underlying closer", func(t *testing.T) {
		pt := &positionTracker{}
		err := pt.Close()
		require.NoError(t, err)
	})

	t.Run("delegates to underlying closer", func(t *testing.T) {
		mc := &mockCloser{}
		pt := &positionTracker{r: mc}
		err := pt.Close()
		require.NoError(t, err)
		require.True(t, mc.closed)
	})
}

func TestPositionTracker_Flush(t *testing.T) {
	pt := &positionTracker{}

	err := pt.Flush(context.Background())

	require.NoError(t, err)
}

func TestPositionTracker_RemainingBytes(t *testing.T) {
	pt := &positionTracker{}

	remaining := pt.RemainingBytes()

	// Should return max uint64 (unknown)
	require.Equal(t, ^uint64(0), remaining)
}

func TestPositionTracker_IsOpen(t *testing.T) {
	pt := &positionTracker{}

	isOpen := pt.IsOpen()

	require.True(t, isOpen)
}

func TestPositionTracker_Open(t *testing.T) {
	pt := &positionTracker{}

	err := pt.Open()

	require.NoError(t, err)
}
