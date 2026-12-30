package parquet_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

// testReader is the method set Reader[T] and ColumnReader share through baseReader.
type testReader interface {
	io.Closer
	CloseContext(ctx context.Context) error
	NumRows() int64
	Footer() *format.FileMetaData
	FileCryptoMetaData() *format.FileCryptoMetaData
	GetFooterSize(ctx context.Context) (uint32, error)
	Schema() *parquet.SchemaHandler
	RowGroupSortingColumns(rowGroupIndex int32) ([]*format.SortingColumn, error)
	ReadColumnIndex(ctx context.Context, rowGroupIndex, columnIndex int32) (*format.ColumnIndex, error)
	ReadOffsetIndex(ctx context.Context, rowGroupIndex, columnIndex int32) (*format.OffsetIndex, error)
	BloomFilterCheck(ctx context.Context, rowGroupIndex, index int32, value any) (bool, error)
	BloomFilterSize(ctx context.Context, rowGroupIndex, index int32) (int32, error)
	DecodeStatisticsMinMax(se *format.SchemaElement, stats *format.Statistics) (minVal, maxVal any, err error)
	GetAllPageHeaders(ctx context.Context, rowGroupIndex, columnIndex int32) ([]parquet.PageHeaderInfo, error)
	GetFirstDataPageHeader(ctx context.Context, rowGroupIndex, columnIndex int32) (*parquet.PageHeaderInfo, error)
	ReadDictionaryPageValues(ctx context.Context, rowGroupIndex, columnIndex int32) ([]any, error)
}

func TestBaseReader(t *testing.T) {
	data := writeSampleStudents(t, 25)
	testCases := map[string]func(ctx context.Context) (testReader, error){
		"reader": func(ctx context.Context) (testReader, error) {
			r, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(2))
			if err != nil {
				return nil, err
			}
			return r, nil
		},
		"column-reader": func(ctx context.Context) (testReader, error) {
			r, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(2))
			if err != nil {
				return nil, err
			}
			return r, nil
		},
	}

	for name, open := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			r, err := open(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()

			require.Equal(t, int64(25), r.NumRows())
			require.NotNil(t, r.Footer())
			require.Nil(t, r.FileCryptoMetaData())
			require.NotNil(t, r.Schema())
			snap := r.Schema()
			origName := snap.SchemaElements[1].Name
			snap.SchemaElements[1].Name = "mutated"
			snap.SchemaElements[1].Type = nil
			require.Equal(t, origName, r.Schema().SchemaElements[1].Name)
			require.NotNil(t, r.Schema().SchemaElements[1].Type)
			fsize, err := r.GetFooterSize(ctx)
			require.NoError(t, err)
			require.Positive(t, fsize)

			sortCols, err := r.RowGroupSortingColumns(0)
			require.NoError(t, err)
			require.Len(t, sortCols, 1)
			colIdx, err := r.ReadColumnIndex(ctx, 0, 0)
			require.NoError(t, err)
			require.NotNil(t, colIdx)
			offIdx, err := r.ReadOffsetIndex(ctx, 0, 0)
			require.NoError(t, err)
			require.NotNil(t, offIdx)
			found, err := r.BloomFilterCheck(ctx, 0, leafIndex(t, r.Schema(), parquet.ColumnPath{"id"}), int64(10))
			require.NoError(t, err)
			require.True(t, found)
			bfSize, err := r.BloomFilterSize(ctx, 0, leafIndex(t, r.Schema(), parquet.ColumnPath{"id"}))
			require.NoError(t, err)
			require.Positive(t, bfSize)
			minVal, maxVal, err := r.DecodeStatisticsMinMax(r.Footer().Schema[1], r.Footer().RowGroups[0].Columns[0].MetaData.Statistics)
			require.NoError(t, err)
			require.Equal(t, int64(0), minVal)
			require.Equal(t, int64(24), maxVal)
			// Column 1 is dictionary-encoded, so its chunk starts with the dictionary page.
			nameMeta := r.Footer().RowGroups[0].Columns[1].MetaData
			headers, err := r.GetAllPageHeaders(ctx, 0, 1)
			require.NoError(t, err)
			require.Greater(t, len(headers), 1)
			require.Equal(t, format.PageType_DICTIONARY_PAGE, headers[0].PageType)
			require.Equal(t, nameMeta.GetDictionaryPageOffset(), headers[0].Offset)
			require.Equal(t, format.PageType_DATA_PAGE, headers[1].PageType)
			require.Equal(t, nameMeta.DataPageOffset, headers[1].Offset)
			require.Positive(t, headers[1].NumValues)
			firstHdr, err := r.GetFirstDataPageHeader(ctx, 0, 1)
			require.NoError(t, err)
			require.Equal(t, headers[1], *firstHdr)
			dictVals, err := r.ReadDictionaryPageValues(ctx, 0, 1)
			require.NoError(t, err)
			require.NotEmpty(t, dictVals)

			// Out-of-range row groups and unknown columns are errors, not panics.
			_, err = r.RowGroupSortingColumns(1)
			require.Error(t, err)
			_, err = r.ReadColumnIndex(ctx, 0, 99)
			require.Error(t, err)
			_, err = r.BloomFilterCheck(ctx, 0, 99, int64(1))
			require.Error(t, err)
			_, err = r.GetAllPageHeaders(ctx, 1, 0)
			require.Error(t, err)

			var nilCtx context.Context
			require.ErrorContains(t, r.CloseContext(nilCtx), "context is nil")

			// A canceled close still closes, later closes are no-ops, and metadata stays readable.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			require.ErrorIs(t, r.CloseContext(canceled), context.Canceled)
			require.NoError(t, r.Close())
			require.NoError(t, r.CloseContext(nilCtx))
			require.Equal(t, int64(25), r.NumRows())
			colIdx, err = r.ReadColumnIndex(ctx, 0, 0)
			require.NoError(t, err)
			require.NotNil(t, colIdx)
		})
	}
}

func TestPageHeadersWithError(t *testing.T) {
	ctx := t.Context()
	type row struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING, encoding=RLE_DICTIONARY"`
	}
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	for range 5 {
		require.NoError(t, w.Write(ctx, row{Name: "a"}))
	}
	require.NoError(t, w.Close())
	r, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()

	want, err := r.GetAllPageHeaders(ctx, 0, 0)
	require.NoError(t, err)
	require.Len(t, want, 2)

	r.Footer().RowGroups[0].Columns[0].MetaData.NumValues = 1
	headers, err := r.GetAllPageHeaders(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)
	require.Equal(t, want, headers)
	first, err := r.GetFirstDataPageHeader(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)
	require.NotNil(t, first)
	require.Equal(t, want[1], *first)

	// With the first page's header unreadable, there is nothing to return with the error.
	copy(buf.Bytes()[want[0].Offset:], bytes.Repeat([]byte{0xFF}, 8))
	broken, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, broken.Close()) }()
	headers, err = broken.GetAllPageHeaders(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)
	require.ErrorContains(t, err, "decode page header")
	require.Empty(t, headers)
	first, err = broken.GetFirstDataPageHeader(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)
	require.Nil(t, first)
}

func TestFileCryptoMetaData(t *testing.T) {
	ctx := t.Context()
	key := []byte("0123456789abcdef")
	keyID := []byte("footer-key-id")
	for _, tc := range []struct {
		name      string
		plaintext bool
	}{
		{"encrypted footer", false},
		{"plaintext footer with encrypted columns", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var data bytes.Buffer
			w, err := parquet.NewWriter[sampleStudent](ctx, &data, parquet.WithFooterKey(key, keyID), parquet.WithPlaintextFooter(tc.plaintext))
			require.NoError(t, err)
			require.NoError(t, w.Write(ctx, sampleStudent{ID: 1}))
			require.NoError(t, w.CloseContext(ctx))

			rows, err := parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data.Bytes()), int64(data.Len()), parquet.WithFooterKey(key))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, rows.Close()) })
			columns, err := parquet.NewColumnReader(ctx, bytes.NewReader(data.Bytes()), int64(data.Len()), parquet.WithFooterKey(key))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, columns.Close()) })
			for _, reader := range []testReader{rows, columns} {
				meta := reader.FileCryptoMetaData()
				if tc.plaintext {
					require.Nil(t, meta)
					continue
				}
				require.NotNil(t, meta)
				require.NotNil(t, meta.GetEncryptionAlgorithm())
				require.Equal(t, keyID, meta.GetKeyMetadata())
			}
		})
	}
}

func TestConcurrentPageInspection(t *testing.T) {
	t.Parallel()
	data := writeSampleStudents(t, 25)
	for name, open := range map[string]func(context.Context) (testReader, error){
		"reader": func(ctx context.Context) (testReader, error) {
			return parquet.NewReader[sampleStudent](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(2))
		},
		"column-reader": func(ctx context.Context) (testReader, error) {
			return parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)), parquet.WithNP(2))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, err := open(t.Context())
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()

			const workers = 12
			start := make(chan struct{})
			errs := make(chan error, workers*3)
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					ctx := t.Context()
					if headers, err := r.GetAllPageHeaders(ctx, 0, 1); err != nil || len(headers) < 2 {
						errs <- fmt.Errorf("GetAllPageHeaders: len=%d err=%v", len(headers), err)
					}
					if first, err := r.GetFirstDataPageHeader(ctx, 0, 1); err != nil || first == nil {
						errs <- fmt.Errorf("GetFirstDataPageHeader: first=%v err=%v", first, err)
					}
					if vals, err := r.ReadDictionaryPageValues(ctx, 0, 1); err != nil || len(vals) == 0 {
						errs <- fmt.Errorf("ReadDictionaryPageValues: len=%d err=%v", len(vals), err)
					}
				}()
			}
			close(start)
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
		})
	}
}
