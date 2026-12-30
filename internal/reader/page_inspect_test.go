package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/pio"
	"github.com/parquet-tools/parquet-go/internal/writer"
)

func TestGetAllPageHeaders(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	t.Run("valid indices", func(t *testing.T) {
		headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotEmpty(t, headers)

		// Verify page headers have sensible values
		for i, header := range headers {
			require.Equal(t, int64(i), header.Index)
			require.Positive(t, header.CompressedSize)
			require.Positive(t, header.UncompressedSize)
			require.Positive(t, header.Offset)
		}
	})

	t.Run("invalid row group index", func(t *testing.T) {
		_, err := pr.GetAllPageHeaders(context.Background(), -1, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")

		_, err = pr.GetAllPageHeaders(context.Background(), 999, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")
	})

	t.Run("invalid column index", func(t *testing.T) {
		_, err := pr.GetAllPageHeaders(context.Background(), 0, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")

		_, err = pr.GetAllPageHeaders(context.Background(), 0, 999)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")
	})

	t.Run("multiple columns", func(t *testing.T) {
		// Test that we can read headers for all columns
		numCols := len(pr.Footer.RowGroups[0].Columns)
		for colIdx := 0; colIdx < numCols; colIdx++ {
			headers, err := pr.GetAllPageHeaders(context.Background(), 0, colIdx)
			require.NoError(t, err)
			require.NotEmpty(t, headers)
		}
	})
}

func TestReadDictionaryPageValues(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(context.Background()) }()

	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, format.PageType_DICTIONARY_PAGE, headers[0].PageType)

	values, err := pr.ReadDictionaryPageValues(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Len(t, values, int(headers[0].NumValues))

	offset := int64(-1)
	pr.Footer.RowGroups[0].Columns[0].MetaData.DictionaryPageOffset = &offset
	_, err = pr.ReadDictionaryPageValues(context.Background(), 0, 0)
	require.ErrorContains(t, err, "invalid column chunk range")
}

func TestReadDictionaryPageValuesWithoutDictionaryOffset(t *testing.T) {
	t.Parallel()

	type row struct {
		Tag  string `parquet:"name=tag, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
		Note string `parquet:"name=note, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
	}
	const tagColumn, noteColumn = 0, 1
	const noDictionary = "row group 0 does not have a dictionary page"
	key := []byte("0123456789abcdef")
	encrypted := func(algorithm writer.EncryptionAlgorithm) []writer.WriterOption {
		return []writer.WriterOption{
			writer.WithEncryptionAlgorithm(algorithm),
			writer.WithFooterKey(key),
			writer.WithPlaintextFooter(true),
			writer.WithColumnEncrypted(columnpath.Path{"tag"}),
			writer.WithColumnEncrypted(columnpath.Path{"note"}),
		}
	}

	// dictionary_page_offset is optional: without it, data_page_offset is where the chunk starts.
	unsetOffset := func(md *format.ColumnMetaData) {
		md.DataPageOffset, md.DictionaryPageOffset = md.GetDictionaryPageOffset(), nil
	}
	empty := func(md *format.ColumnMetaData) {
		md.NumValues, md.TotalCompressedSize, md.TotalUncompressedSize = 0, 0, 0
	}
	unchanged := func(*format.ColumnMetaData) {}
	tests := map[string]struct {
		column int
		change func(*format.ColumnMetaData)
		errMsg string
	}{
		"offset set":             {tagColumn, unchanged, ""},
		"offset unset":           {tagColumn, unsetOffset, ""},
		"dictionary not found":   {tagColumn, func(md *format.ColumnMetaData) { md.DictionaryPageOffset = nil }, noDictionary},
		"no dictionary":          {noteColumn, unchanged, noDictionary},
		"no pages":               {noteColumn, empty, noDictionary},
		"values without pages":   {noteColumn, func(md *format.ColumnMetaData) { md.TotalCompressedSize = 0 }, "invalid column chunk range"},
		"offset at a data page":  {noteColumn, func(md *format.ColumnMetaData) { md.DictionaryPageOffset = &md.DataPageOffset }, "expected dictionary page"},
		"first header cut short": {tagColumn, func(md *format.ColumnMetaData) { unsetOffset(md); md.TotalCompressedSize = 1 }, "read page header"},
		"negative chunk size":    {noteColumn, func(md *format.ColumnMetaData) { md.TotalCompressedSize = -1 }, "invalid column chunk range"},
	}

	for fileName, file := range map[string]struct {
		writerOptions []writer.WriterOption
		readerOptions []ReaderOption
	}{
		"plaintext":   {},
		"AES-GCM":     {encrypted(writer.EncryptionAESGCMV1), []ReaderOption{WithFooterKey(key)}},
		"AES-GCM-CTR": {encrypted(writer.EncryptionAESGCMCTRV1), []ReaderOption{WithFooterKey(key)}},
	} {
		for _, version := range []int32{1, 2} {
			var buf bytes.Buffer
			options := append([]writer.WriterOption{writer.WithNP(1), writer.WithPageSize(64), writer.WithDataPageVersion(version)}, file.writerOptions...)
			pw, err := writer.NewParquetWriter(t.Context(), &buf, new(row), options...)
			require.NoError(t, err)
			for i := range 60 {
				require.NoError(t, pw.Write(t.Context(), row{Tag: fmt.Sprintf("tag-%d", i%3), Note: fmt.Sprintf("note-%d", i)}))
			}
			require.NoError(t, pw.WriteStop(t.Context()))
			data := buf.Bytes()

			if file.readerOptions != nil {
				t.Run(fmt.Sprintf("%s/v%d/missing key", fileName, version), func(t *testing.T) {
					t.Parallel()
					pr, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), new(row), WithNP(1))
					require.NoError(t, err)
					defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

					// Only the encrypted page header tells whether there is a dictionary.
					columns := pr.Footer.RowGroups[0].Columns
					unsetOffset(columns[tagColumn].MetaData)
					for _, column := range []int{tagColumn, noteColumn} {
						_, err = pr.ReadDictionaryPageValues(t.Context(), 0, column)
						require.ErrorIs(t, err, ErrColumnKeyRequired)
					}
					empty(columns[noteColumn].MetaData)
					_, err = pr.ReadDictionaryPageValues(t.Context(), 0, noteColumn)
					require.ErrorIs(t, err, ErrColumnKeyRequired)
				})
			}

			for name, tt := range tests {
				t.Run(fmt.Sprintf("%s/v%d/%s", fileName, version, name), func(t *testing.T) {
					t.Parallel()
					pr, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), new(row), append([]ReaderOption{WithNP(1)}, file.readerOptions...)...)
					require.NoError(t, err)
					defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

					columns := pr.Footer.RowGroups[0].Columns
					require.True(t, columns[tagColumn].MetaData.IsSetDictionaryPageOffset())
					require.Less(t, columns[tagColumn].MetaData.GetDictionaryPageOffset(), columns[tagColumn].MetaData.GetDataPageOffset())
					require.False(t, columns[noteColumn].MetaData.IsSetDictionaryPageOffset())

					tt.change(columns[tt.column].MetaData)
					values, err := pr.ReadDictionaryPageValues(t.Context(), 0, tt.column)
					if tt.errMsg != "" {
						require.ErrorContains(t, err, tt.errMsg)
						return
					}
					require.NoError(t, err)
					require.Equal(t, []any{"tag-0", "tag-1", "tag-2"}, values)
				})
			}
		}
	}
}

func TestGetAllPageHeaders_AllPageTypes(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	// Read all page headers from the first column (which should have dictionary)
	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)

	// Verify we have different page types
	pageTypes := make(map[format.PageType]bool)
	for _, header := range headers {
		pageTypes[header.PageType] = true
	}

	// We should have at least a dictionary page and data pages
	require.True(t, pageTypes[format.PageType_DICTIONARY_PAGE] || pageTypes[format.PageType_DATA_PAGE],
		"Should have dictionary or data pages")
}

func TestGetFirstDataPageHeader(t *testing.T) {
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	t.Run("compare with first data page from GetAllPageHeaders", func(t *testing.T) {
		// Get all page headers
		allHeaders, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotEmpty(t, allHeaders)

		// Find the first data page in all headers
		var firstDataPageFromAll *PageHeaderInfo
		for i := range allHeaders {
			if allHeaders[i].PageType == format.PageType_DATA_PAGE ||
				allHeaders[i].PageType == format.PageType_DATA_PAGE_V2 {
				firstDataPageFromAll = &allHeaders[i]
				break
			}
		}
		require.NotNil(t, firstDataPageFromAll, "Should have at least one data page")

		// Get first data page header directly
		firstDataPageHeader, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotNil(t, firstDataPageHeader)

		// Compare the two results - they should match
		require.Equal(t, firstDataPageFromAll.Offset, firstDataPageHeader.Offset)
		require.Equal(t, firstDataPageFromAll.PageType, firstDataPageHeader.PageType)
		require.Equal(t, firstDataPageFromAll.CompressedSize, firstDataPageHeader.CompressedSize)
		require.Equal(t, firstDataPageFromAll.UncompressedSize, firstDataPageHeader.UncompressedSize)
		require.Equal(t, firstDataPageFromAll.NumValues, firstDataPageHeader.NumValues)
		require.Equal(t, firstDataPageFromAll.Encoding, firstDataPageHeader.Encoding)
		require.Equal(t, firstDataPageFromAll.DefLevelEncoding, firstDataPageHeader.DefLevelEncoding)
		require.Equal(t, firstDataPageFromAll.RepLevelEncoding, firstDataPageHeader.RepLevelEncoding)
		require.Equal(t, firstDataPageFromAll.HasStatistics, firstDataPageHeader.HasStatistics)
		require.Equal(t, firstDataPageFromAll.HasCRC, firstDataPageHeader.HasCRC)

		// Index is the page's position in the column chunk, so pages before the first data page count.
		require.Positive(t, firstDataPageFromAll.Index)
		require.Equal(t, firstDataPageFromAll.Index, firstDataPageHeader.Index)
	})

	t.Run("valid indices", func(t *testing.T) {
		header, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)
		require.NotNil(t, header)

		// Verify it's actually a data page
		require.True(t,
			header.PageType == format.PageType_DATA_PAGE ||
				header.PageType == format.PageType_DATA_PAGE_V2,
			"Should return a data page type")

		// Verify basic fields have sensible values
		require.Positive(t, header.CompressedSize)
		require.Positive(t, header.UncompressedSize)
		require.Positive(t, header.Offset)
		require.Positive(t, header.NumValues)
	})

	t.Run("invalid row group index", func(t *testing.T) {
		_, err := pr.GetFirstDataPageHeader(context.Background(), -1, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")

		_, err = pr.GetFirstDataPageHeader(context.Background(), 999, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid row group index")
	})

	t.Run("invalid column index", func(t *testing.T) {
		_, err := pr.GetFirstDataPageHeader(context.Background(), 0, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")

		_, err = pr.GetFirstDataPageHeader(context.Background(), 0, 999)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid column index")
	})

	t.Run("multiple columns", func(t *testing.T) {
		// Test that we can read first data page header for all columns
		numCols := len(pr.Footer.RowGroups[0].Columns)
		for colIdx := 0; colIdx < numCols; colIdx++ {
			header, err := pr.GetFirstDataPageHeader(context.Background(), 0, colIdx)
			require.NoError(t, err)
			require.NotNil(t, header)
			require.True(t,
				header.PageType == format.PageType_DATA_PAGE ||
					header.PageType == format.PageType_DATA_PAGE_V2,
				"Column %d should have a data page", colIdx)
		}
	})

	t.Run("skips dictionary page if present", func(t *testing.T) {
		// Check if column 0 has a dictionary page
		col := pr.Footer.RowGroups[0].Columns[0]
		if col.MetaData.DictionaryPageOffset != nil {
			// This column has a dictionary page
			allHeaders, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
			require.NoError(t, err)

			// First page in all headers might be dictionary
			if allHeaders[0].PageType == format.PageType_DICTIONARY_PAGE {
				// Get first data page header - should skip the dictionary
				firstDataPage, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
				require.NoError(t, err)

				// Should not be a dictionary page
				require.NotEqual(t, format.PageType_DICTIONARY_PAGE, firstDataPage.PageType)
				require.True(t,
					firstDataPage.PageType == format.PageType_DATA_PAGE ||
						firstDataPage.PageType == format.PageType_DATA_PAGE_V2)

				// Offset should be different from dictionary page
				require.NotEqual(t, allHeaders[0].Offset, firstDataPage.Offset)
			}
		}
	})

	t.Run("encoding matches expected type", func(t *testing.T) {
		header, err := pr.GetFirstDataPageHeader(context.Background(), 0, 0)
		require.NoError(t, err)

		// Verify encoding is a valid data page encoding
		validEncodings := []format.Encoding{
			format.Encoding_PLAIN,
			format.Encoding_RLE_DICTIONARY,
			format.Encoding_PLAIN_DICTIONARY,
			format.Encoding_DELTA_BINARY_PACKED,
			format.Encoding_DELTA_LENGTH_BYTE_ARRAY,
			format.Encoding_DELTA_BYTE_ARRAY,
			format.Encoding_BYTE_STREAM_SPLIT,
		}

		found := false
		for _, validEnc := range validEncodings {
			if header.Encoding == validEnc {
				found = true
				break
			}
		}
		require.True(t, found, "Encoding %v should be a valid data page encoding", header.Encoding)
	})
}

func TestReadAllPageHeaders_ViaGetAllPageHeaders(t *testing.T) {
	// Test using the non-deprecated GetAllPageHeaders API
	pr, err := OpenFile(context.Background(), dictPageFile, new(TestPageRecord), WithNP(4))
	require.NoError(t, err)
	defer func() {
		_ = pr.ReadStop(context.Background())
	}()

	require.NotEmpty(t, pr.Footer.RowGroups)
	require.NotEmpty(t, pr.Footer.RowGroups[0].Columns)

	// Use the non-deprecated API
	headers, err := pr.GetAllPageHeaders(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEmpty(t, headers)
}

func TestPageInspectionBuffersHeaderReads(t *testing.T) {
	data, err := os.ReadFile(dictPageFile)
	require.NoError(t, err)
	src := &countedReaderAt{Reader: bytes.NewReader(data), errAt: -1}
	ctx := t.Context()
	pr, err := NewParquetReader(ctx, src, int64(len(data)), new(TestPageRecord), WithNP(1), WithTailPrefetchSize(-1), WithReadCoalesceGap(-1))
	require.NoError(t, err)
	defer func() { _ = pr.ReadStop(ctx) }()

	// Find a column with a dictionary page so all three inspection APIs run on it.
	colIdx := -1
	for i, c := range pr.Footer.RowGroups[0].Columns {
		if c.MetaData != nil && c.MetaData.IsSetDictionaryPageOffset() {
			colIdx = i
			break
		}
	}
	require.GreaterOrEqual(t, colIdx, 0)

	before := src.calls.Load()
	headers, err := pr.GetAllPageHeaders(ctx, 0, colIdx)
	require.NoError(t, err)
	require.NotEmpty(t, headers)
	require.EqualValues(t, len(headers), src.calls.Load()-before, "GetAllPageHeaders should issue one ReadAt per page header")

	before = src.calls.Load()
	first, err := pr.GetFirstDataPageHeader(ctx, 0, colIdx)
	require.NoError(t, err)
	require.NotNil(t, first)
	require.EqualValues(t, first.Index+1, src.calls.Load()-before, "GetFirstDataPageHeader should issue one ReadAt per scanned page header")

	before = src.calls.Load()
	vals, err := pr.ReadDictionaryPageValues(ctx, 0, colIdx)
	require.NoError(t, err)
	require.NotEmpty(t, vals)
	require.EqualValues(t, 2, src.calls.Load()-before, "ReadDictionaryPageValues should issue one ReadAt for header and one for body")
}

type rangeRecordingReaderAt struct {
	*bytes.Reader
	mu     sync.Mutex
	ranges []pio.ByteRange
}

func (r *rangeRecordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	r.ranges = append(r.ranges, pio.ByteRange{Offset: off, Length: int64(len(p))})
	r.mu.Unlock()
	return r.Reader.ReadAt(p, off)
}

func (r *rangeRecordingReaderAt) reset() {
	r.mu.Lock()
	r.ranges = nil
	r.mu.Unlock()
}

func TestPageInspectionBoundsAndLargeHeader(t *testing.T) {
	ctx := t.Context()

	t.Run("small_dictionary_chunk_does_not_read_past_chunk_end", func(t *testing.T) {
		type row struct {
			Tag   string `parquet:"name=tag, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN_DICTIONARY"`
			Other string `parquet:"name=other, type=BYTE_ARRAY, convertedtype=UTF8"`
		}
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithNP(1))
		require.NoError(t, err)
		for range 3 {
			require.NoError(t, pw.Write(ctx, row{Tag: "a", Other: strings.Repeat("z", 2048)}))
		}
		require.NoError(t, pw.WriteStop(ctx))
		data := buf.Bytes()

		src := &rangeRecordingReaderAt{Reader: bytes.NewReader(data)}
		pr, err := NewParquetReader(ctx, src, int64(len(data)), new(row), WithNP(1), WithTailPrefetchSize(-1), WithReadCoalesceGap(-1))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(ctx) }()

		md := pr.Footer.RowGroups[0].Columns[0].MetaData
		require.True(t, md.IsSetDictionaryPageOffset())
		chunkStart, chunkEnd, err := indexedChunkRange(md)
		require.NoError(t, err)
		require.Less(t, chunkEnd-chunkStart, int64(pageHeaderReadBuffer), "chunk must be smaller than the header read buffer")

		assertWithinChunk := func(op string) {
			t.Helper()
			require.NotEmpty(t, src.ranges, op)
			for _, rng := range src.ranges {
				require.GreaterOrEqual(t, rng.Offset, chunkStart, "%s read before chunk start", op)
				require.LessOrEqual(t, rng.Offset+rng.Length, chunkEnd, "%s read past chunk end", op)
			}
		}

		src.reset()
		headers, err := pr.GetAllPageHeaders(ctx, 0, 0)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(headers), 2)
		assertWithinChunk("GetAllPageHeaders")

		src.reset()
		first, err := pr.GetFirstDataPageHeader(ctx, 0, 0)
		require.NoError(t, err)
		require.NotNil(t, first)
		assertWithinChunk("GetFirstDataPageHeader")

		src.reset()
		vals, err := pr.ReadDictionaryPageValues(ctx, 0, 0)
		require.NoError(t, err)
		require.Equal(t, []any{"a"}, vals)
		assertWithinChunk("ReadDictionaryPageValues")

		// A dictionary body extending past chunkEnd fails instead of reading into the next column.
		dictHeaderSize := headers[1].Offset - headers[0].Offset - int64(headers[0].CompressedSize)
		require.Greater(t, headers[0].CompressedSize, int32(1))
		origTotal := md.TotalCompressedSize
		md.TotalCompressedSize = dictHeaderSize + 1
		shortEnd := chunkStart + md.TotalCompressedSize
		src.reset()
		_, err = pr.ReadDictionaryPageValues(ctx, 0, 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.ErrorContains(t, err, "read page data")
		for _, rng := range src.ranges {
			require.GreaterOrEqual(t, rng.Offset, chunkStart)
			require.LessOrEqual(t, rng.Offset+rng.Length, shortEnd)
		}
		md.TotalCompressedSize = origTotal

		// A dictionary offset at or past chunkEnd is rejected before reading.
		pastEnd := md.GetDataPageOffset() + md.GetTotalCompressedSize()
		md.DictionaryPageOffset = &pastEnd
		_, err = pr.ReadDictionaryPageValues(ctx, 0, 0)
		require.ErrorContains(t, err, "extends past column chunk end")

		_, _, err = readPageHeaderBounded(ctx, bytes.NewReader(nil), -1, 10, nil, 1024)
		require.ErrorContains(t, err, "seek to page")
	})

	t.Run("header_larger_than_read_buffer", func(t *testing.T) {
		type row struct {
			Payload string `parquet:"name=payload, type=BYTE_ARRAY, convertedtype=UTF8, encoding=PLAIN"`
		}
		// Large min/max statistics make each plaintext PageHeader exceed the 1 KiB buffer.
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithNP(1), writer.WithPageSize(1024))
		require.NoError(t, err)
		for i := range 3 {
			val := strings.Repeat(string(rune('a'+i)), pageHeaderReadBuffer*2)
			require.NoError(t, pw.Write(ctx, row{Payload: val}))
		}
		require.NoError(t, pw.WriteStop(ctx))
		data := buf.Bytes()

		pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(row), WithNP(1), WithTailPrefetchSize(-1), WithReadCoalesceGap(-1))
		require.NoError(t, err)
		defer func() { _ = pr.ReadStop(ctx) }()

		headers, err := pr.GetAllPageHeaders(ctx, 0, 0)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(headers), 2)
		// Confirm the first header actually spanned more than pageHeaderReadBuffer bytes.
		require.Greater(t, headers[1].Offset-headers[0].Offset-int64(headers[0].CompressedSize), int64(pageHeaderReadBuffer))

		first, err := pr.GetFirstDataPageHeader(ctx, 0, 0)
		require.NoError(t, err)
		require.Equal(t, headers[0].Offset, first.Offset)
		require.Equal(t, headers[0].NumValues, first.NumValues)
	})
}

type concurrentInspectRow struct {
	A string `parquet:"name=a, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	B string `parquet:"name=b, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
	C string `parquet:"name=c, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY"`
}

type inspectCtxTag struct{}

func writeConcurrentInspectFixture(t *testing.T, opts ...writer.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	allOpts := append([]writer.WriterOption{writer.WithNP(1), writer.WithPageSize(64)}, opts...)
	pw, err := writer.NewParquetWriter(t.Context(), &buf, new(concurrentInspectRow), allOpts...)
	require.NoError(t, err)
	for i := range 40 {
		require.NoError(t, pw.Write(t.Context(), concurrentInspectRow{
			A: fmt.Sprintf("a-%d", i%3),
			B: fmt.Sprintf("b-%d", i%3),
			C: fmt.Sprintf("c-%d", i%3),
		}))
	}
	require.NoError(t, pw.WriteStop(t.Context()))
	return buf.Bytes()
}

// stripEncryptedColumnMetadata drops optional encrypted_column_metadata in a signed plaintext-footer file so open does not resolve keys before inspection runs.
func stripEncryptedColumnMetadata(t *testing.T, data, key []byte) []byte {
	t.Helper()
	size := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	start := len(data) - 8 - size
	section := data[start : len(data)-8]
	footer, err := readFileMetaDataFromBytes(t.Context(), section[:len(section)-28])
	require.NoError(t, err)
	for _, rg := range footer.RowGroups {
		for _, col := range rg.Columns {
			col.EncryptedColumnMetadata = nil
		}
	}
	footerBytes := serializeThrift(t, footer)
	alg := footer.GetEncryptionAlgorithm().GetAES_GCM_V1()
	aad := encryption.AAD(alg.GetAadPrefix(), alg.GetAadFileUnique(), encryption.ModuleFooter, 0, 0, 0)
	sig := signPlaintextFooter(t, key, aad, footerBytes)
	newSection := append(footerBytes, sig...)
	out := append([]byte(nil), data[:start]...)
	out = append(out, newSection...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(newSection)))
	return append(out, common.MagicBytes...)
}

func checkConcurrentInspectWorker(ctx context.Context, pr *ParquetReader, id, col, hiddenCol int, deniedErr error, wantDict [][]any) error {
	headers, err := pr.GetAllPageHeaders(ctx, 0, col)
	if col == hiddenCol {
		if !errors.Is(err, deniedErr) {
			return fmt.Errorf("worker %d GetAllPageHeaders: got %v, want %v", id, err, deniedErr)
		}
	} else if err != nil || len(headers) < 2 {
		return fmt.Errorf("worker %d GetAllPageHeaders: len=%d err=%v", id, len(headers), err)
	}

	first, err := pr.GetFirstDataPageHeader(ctx, 0, col)
	if col == hiddenCol {
		if !errors.Is(err, deniedErr) {
			return fmt.Errorf("worker %d GetFirstDataPageHeader: got %v, want %v", id, err, deniedErr)
		}
	} else if err != nil || first == nil || first.PageType != format.PageType_DATA_PAGE {
		return fmt.Errorf("worker %d GetFirstDataPageHeader: first=%v err=%v", id, first, err)
	}

	vals, err := pr.ReadDictionaryPageValues(ctx, 0, col)
	if col == hiddenCol {
		if !errors.Is(err, deniedErr) {
			return fmt.Errorf("worker %d ReadDictionaryPageValues: got %v, want %v", id, err, deniedErr)
		}
	} else if err != nil || fmt.Sprint(vals) != fmt.Sprint(wantDict[col]) {
		return fmt.Errorf("worker %d ReadDictionaryPageValues: vals=%v err=%v", id, vals, err)
	}
	return nil
}

func runConcurrentPageInspection(t *testing.T, pr *ParquetReader, hiddenCol int, deniedErr error) {
	t.Helper()
	wantDict := [][]any{
		{"a-0", "a-1", "a-2"},
		{"b-0", "b-1", "b-2"},
		{"c-0", "c-1", "c-2"},
	}
	const workers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			ctx := context.WithValue(t.Context(), inspectCtxTag{}, fmt.Sprintf("worker-%d", id))
			if err := checkConcurrentInspectWorker(ctx, pr, id, id%3, hiddenCol, deniedErr, wantDict); err != nil {
				errs <- err
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestPageInspectionConcurrent(t *testing.T) {
	t.Parallel()

	footerKey := []byte("0123456789abcdef")
	colKeyB := []byte("fedcba9876543210")
	colKeyC := []byte("abcdef0123456789")
	footerMeta := []byte("footer-key-id")
	colMetaB := []byte("col-b-key-id")
	colMetaC := []byte("col-c-key-id")
	deniedErr := errors.New("access denied")

	t.Run("plaintext", func(t *testing.T) {
		t.Parallel()
		data := writeConcurrentInspectFixture(t)
		pr, err := NewParquetReader(t.Context(), bytes.NewReader(data), int64(len(data)), new(concurrentInspectRow), WithNP(1))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		runConcurrentPageInspection(t, pr, -1, deniedErr)
	})

	t.Run("encrypted footer with key retriever and hidden column", func(t *testing.T) {
		t.Parallel()
		data := writeConcurrentInspectFixture(t,
			writer.WithFooterKey(footerKey, footerMeta),
			writer.WithColumnEncrypted(columnpath.Path{"a"}),
			writer.WithColumnEncrypted(columnpath.Path{"b"}, writer.ColumnKey(colKeyB, colMetaB)),
			writer.WithColumnEncrypted(columnpath.Path{"c"}, writer.ColumnKey(colKeyC, colMetaC)),
		)
		retriever := func(_ context.Context, meta []byte) ([]byte, error) {
			switch string(meta) {
			case string(footerMeta):
				return footerKey, nil
			case string(colMetaB):
				return colKeyB, nil
			case string(colMetaC):
				return nil, deniedErr
			default:
				return nil, nil
			}
		}
		pr, err := NewParquetColumnReader(t.Context(), bytes.NewReader(data), int64(len(data)), WithNP(1), WithKeyRetriever(retriever))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		runConcurrentPageInspection(t, pr, 2, deniedErr)
	})

	t.Run("plaintext footer with deferred footer and column key resolution", func(t *testing.T) {
		t.Parallel()
		data := stripEncryptedColumnMetadata(t, writeConcurrentInspectFixture(t,
			writer.WithFooterKey(footerKey, footerMeta),
			writer.WithPlaintextFooter(true),
			writer.WithColumnEncrypted(columnpath.Path{"a"}),
			writer.WithColumnEncrypted(columnpath.Path{"b"}),
			writer.WithColumnEncrypted(columnpath.Path{"c"}, writer.ColumnKey(colKeyC, colMetaC)),
		), footerKey)
		var sawFooterInspectCtx, sawColInspectCtx atomic.Bool
		retriever := func(ctx context.Context, meta []byte) ([]byte, error) {
			tag, _ := ctx.Value(inspectCtxTag{}).(string)
			switch string(meta) {
			case string(footerMeta):
				// Return no key for the signing metadata at open so resolvedFooterKey stays empty until inspection.
				return nil, nil
			case "":
				if strings.HasPrefix(tag, "worker-") {
					sawFooterInspectCtx.Store(true)
				}
				return footerKey, nil
			case string(colMetaC):
				if strings.HasPrefix(tag, "worker-") {
					sawColInspectCtx.Store(true)
				}
				return colKeyC, nil
			default:
				return nil, nil
			}
		}
		openCtx := context.WithValue(t.Context(), inspectCtxTag{}, "open")
		pr, err := NewParquetColumnReader(openCtx, bytes.NewReader(data), int64(len(data)), WithNP(1), WithKeyRetriever(retriever))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()
		require.Empty(t, pr.loadResolvedFooterKey())

		runConcurrentPageInspection(t, pr, -1, deniedErr)
		require.True(t, sawFooterInspectCtx.Load(), "footer key lookup should receive the inspection caller's context")
		require.True(t, sawColInspectCtx.Load(), "column key lookup should receive the inspection caller's context")
	})

	t.Run("deferred footer key retries after canceled inspection", func(t *testing.T) {
		t.Parallel()
		data := stripEncryptedColumnMetadata(t, writeConcurrentInspectFixture(t,
			writer.WithFooterKey(footerKey, footerMeta),
			writer.WithPlaintextFooter(true),
			writer.WithColumnEncrypted(columnpath.Path{"a"}),
		), footerKey)
		canceledCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		retriever := func(ctx context.Context, meta []byte) ([]byte, error) {
			if string(meta) == string(footerMeta) {
				return nil, nil
			}
			if ctx == canceledCtx {
				cancel()
				return nil, fmt.Errorf("lookup: %w", ctx.Err())
			}
			return footerKey, nil
		}
		pr, err := NewParquetColumnReader(t.Context(), bytes.NewReader(data), int64(len(data)), WithNP(1), WithKeyRetriever(retriever))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.ReadStop(context.Background())) }()

		_, err = pr.GetFirstDataPageHeader(canceledCtx, 0, 0)
		require.ErrorIs(t, err, context.Canceled)

		first, err := pr.GetFirstDataPageHeader(t.Context(), 0, 0)
		require.NoError(t, err)
		require.NotNil(t, first)
		require.Equal(t, format.PageType_DATA_PAGE, first.PageType)
	})
}
