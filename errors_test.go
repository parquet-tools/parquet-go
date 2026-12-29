package parquet_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

func TestSentinelErrors(t *testing.T) {
	ctx := context.Background()

	// ErrInvalidOption
	_, err := parquet.NewReader[any](ctx, nil, 0)
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(nil), -1)
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(make([]byte, 16)), 16, parquet.WithNP(0))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)
	_, err = parquet.NewReader[any](ctx, bytes.NewReader(make([]byte, 16)), 16, parquet.WithBatchSize(0))
	require.ErrorIs(t, err, parquet.ErrInvalidOption)

	// ErrInvalidFile
	_, err = parquet.NewReader[any](ctx, bytes.NewReader([]byte("not-parquet-data")), 16)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)

	// Valid file for schema mismatch & encryption sentinels.
	type srcRow struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	var buf bytes.Buffer
	pw, err := parquet.NewWriter[srcRow](ctx, &buf, parquet.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, srcRow{ID: 1}))
	require.NoError(t, pw.Close())
	require.ErrorIs(t, pw.Write(ctx, srcRow{}), parquet.ErrWriterClosed)
	data := buf.Bytes()

	// ErrSchemaMismatch
	type wrongRow struct {
		ID string `parquet:"name=id, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	_, err = parquet.NewReader[wrongRow](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[int](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	_, err = parquet.NewReader[*int](ctx, bytes.NewReader(data), int64(len(data)))
	require.ErrorIs(t, err, parquet.ErrSchemaMismatch)

	// ErrDecryption (unencrypted file with RequireEncryption)
	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithRequireEncryption(true))
	require.ErrorIs(t, err, parquet.ErrDecryption)

	// ErrMissingKey (encrypted file without key)
	var encBuf bytes.Buffer
	epw, err := parquet.NewWriter[srcRow](
		ctx, &encBuf,
		parquet.WithNP(1),
		parquet.WithFooterKey([]byte("0123456789012345"), []byte("kf")),
		parquet.WithColumnEncrypted(parquet.ColumnPath{"id"}, parquet.ColumnFooterKey()),
	)
	require.NoError(t, err)
	require.NoError(t, epw.Write(ctx, srcRow{ID: 1}))
	require.NoError(t, epw.Close())
	encData := encBuf.Bytes()

	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(encData), int64(len(encData)))
	require.ErrorIs(t, err, parquet.ErrMissingKey)

	// ErrDecryption (wrong footer key)
	_, err = parquet.NewReader[srcRow](ctx, bytes.NewReader(encData), int64(len(encData)), parquet.WithFooterKey([]byte("9999999999999999")))
	require.ErrorIs(t, err, parquet.ErrDecryption)
}

func TestColumnTypeError(t *testing.T) {
	type inner struct {
		Price int32 `parquet:"name=price, type=INT32"`
	}
	type row struct {
		ID   int32 `parquet:"name=id, type=INT32"`
		Item inner `parquet:"name=item"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{ID: 7, Item: inner{Price: 1}}))
	require.NoError(t, w.Close())
	data := withFooter(t, buf.Bytes(), func(footer *format.FileMetaData) {
		footer.Schema[3].LogicalType = &format.LogicalType{DECIMAL: &format.DecimalType{Precision: 0, Scale: 5}}
	})
	check := func(err error) {
		var columnType *parquet.ColumnTypeError
		require.ErrorAs(t, err, &columnType)
		require.Equal(t, parquet.ColumnPath{"item", "price"}, columnType.Column)
		require.EqualError(t, columnType, "column item.price: invalid schema element: invalid DECIMAL precision 0 and scale 5")
		require.ErrorIs(t, err, parquet.ErrInvalidFile)
	}

	_, err = parquet.NewReader[any](ctx, bytes.NewReader(data), int64(len(data)))
	check(err)

	columns, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, columns.Close()) }()
	_, _, _, err = columns.ReadColumn(ctx, leafIndex(t, columns.Schema(), parquet.ColumnPath{"item", "price"}), 1)
	check(err)

	// Leaving the column out reads the rest.
	type idRow struct {
		ID int32 `parquet:"name=id, type=INT32"`
	}
	r, err := parquet.NewReader[idRow](ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	rows := make([]idRow, 1)
	_, err = r.Read(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, []idRow{{7}}, rows)
}

type brokenFileItem struct {
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=RLE_DICTIONARY, bloomfilter=true"`
}

type brokenFileRow struct {
	ID    int32          `parquet:"name=id, type=INT32"`
	Item  brokenFileItem `parquet:"name=item"`
	Score *float32       `parquet:"name=score, type=FLOAT, repetitiontype=OPTIONAL"`
}

const brokenFileRows = 40 // in each of the two row groups

// writeBrokenFileRows writes the valid file that the format error tests break.
func writeBrokenFileRows(t *testing.T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[brokenFileRow](ctx, &buf, append([]parquet.WriterOption{
		parquet.WithNP(1), parquet.WithPageSize(64), parquet.WithWriteCRC(true), parquet.WithCompressionCodec(format.CompressionCodec_SNAPPY),
	}, opts...)...)
	require.NoError(t, err)
	for i := range 2 * brokenFileRows {
		score := float32(i)
		require.NoError(t, w.Write(ctx, brokenFileRow{ID: int32(i), Item: brokenFileItem{Name: fmt.Sprintf("name-%d", i%5)}, Score: &score}))
		if i == brokenFileRows-1 {
			require.NoError(t, w.Flush(ctx))
		}
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// withPage copies a column chunk to the end of the file with one of its pages changed, and returns the file and where that page now starts.
func withPage(t *testing.T, data []byte, rowGroup, column, page int32, change func(*format.PageHeader, []byte) []byte) ([]byte, int64) {
	t.Helper()
	ctx := t.Context()
	r, err := parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	infos, err := r.GetAllPageHeaders(ctx, rowGroup, column)
	require.NoError(t, err)
	require.Greater(t, len(infos), int(page))
	size, err := r.GetFooterSize(ctx)
	require.NoError(t, err)

	pagesEnd := len(data) - 8 - int(size)
	out := bytes.Clone(data[:pagesEnd])
	starts := make([]int64, len(infos))
	for i, info := range infos {
		in := thrift.NewTMemoryBuffer()
		_, err := in.Write(data[info.Offset:pagesEnd])
		require.NoError(t, err)
		header := format.NewPageHeader()
		require.NoError(t, header.Read(ctx, thrift.NewTCompactProtocolConf(in, nil)))
		body := bytes.Clone(in.Next(int(header.CompressedPageSize)))
		if i == int(page) {
			body = change(header, body)
		}
		starts[i] = int64(len(out))
		serialized := thrift.NewTMemoryBuffer()
		require.NoError(t, header.Write(ctx, thrift.NewTCompactProtocolConf(serialized, nil)))
		out = append(append(out, serialized.Bytes()...), body...)
	}
	chunkSize := int64(len(out)) - starts[0]
	return withFooter(t, append(out, data[pagesEnd:]...), func(footer *format.FileMetaData) {
		meta := footer.RowGroups[rowGroup].Columns[column].MetaData
		meta.TotalCompressedSize, meta.DataPageOffset = chunkSize, starts[0]
		if meta.DictionaryPageOffset != nil {
			meta.DictionaryPageOffset, meta.DataPageOffset = &starts[0], starts[1]
		}
	}), starts[page]
}

// formatErrorParts returns every broken part that err names, without the cause of each.
func formatErrorParts(err error) []error {
	var parts []error
	if e := (*parquet.FooterError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.FooterError{})
	}
	if e := (*parquet.ColumnChunkError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.ColumnChunkError{Column: e.Column, RowGroup: e.RowGroup})
	}
	if e := (*parquet.PageError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.PageError{Column: e.Column, RowGroup: e.RowGroup, Offset: e.Offset})
	}
	if e := (*parquet.ChecksumError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.ChecksumError{Column: e.Column, RowGroup: e.RowGroup, Offset: e.Offset})
	}
	if e := (*parquet.IndexError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.IndexError{Column: e.Column, RowGroup: e.RowGroup})
	}
	if e := (*parquet.TextError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.TextError{Column: e.Column})
	}
	if e := (*parquet.VariantError)(nil); errors.As(err, &e) {
		parts = append(parts, &parquet.VariantError{Column: e.Column})
	}
	return parts
}

// readBrokenFile opens data and passes the reader to read.
func readBrokenFile(t *testing.T, data io.ReaderAt, size int64, read func(context.Context, *parquet.ColumnReader) error, opts ...parquet.ReaderOption) error {
	t.Helper()
	ctx := t.Context()
	r, err := parquet.NewColumnReader(ctx, data, size, opts...)
	if err != nil {
		return err
	}
	defer func() { require.NoError(t, r.Close()) }()
	return read(ctx, r)
}

// readAllRows reads every row, which also opens every column.
func readAllRows(ctx context.Context, data io.ReaderAt, size int64, opts ...parquet.ReaderOption) error {
	r, err := parquet.NewReader[any](ctx, data, size, opts...)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	if _, err = r.Read(ctx, make([]any, 2*brokenFileRows)); err != nil && err != io.EOF {
		return err
	}
	return nil
}

func TestFormatErrors(t *testing.T) {
	const id, name, score = 0, 1, 2 // column chunks
	paths := []parquet.ColumnPath{{"id"}, {"item", "name"}, {"score"}}
	valid := writeBrokenFileRows(t)
	size := int64(len(valid))
	require.NoError(t, readAllRows(t.Context(), bytes.NewReader(valid), size, parquet.WithEnforceUTF8(true)))

	type readFunc = func(context.Context, *parquet.ColumnReader) error
	open := func(context.Context, *parquet.ColumnReader) error { return nil }
	readColumn := func(column int64) readFunc {
		return func(ctx context.Context, r *parquet.ColumnReader) error {
			_, _, _, err := r.ReadColumn(ctx, leafAt(r.Schema(), column), 2*brokenFileRows)
			return err
		}
	}
	skipColumn := func(column, rows int64) readFunc {
		return func(ctx context.Context, r *parquet.ColumnReader) error {
			return r.SkipColumnRows(ctx, leafAt(r.Schema(), column), rows)
		}
	}
	allHeaders := func(rowGroup, column int32) readFunc {
		return func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.GetAllPageHeaders(ctx, rowGroup, column)
			return err
		}
	}
	firstHeader := func(rowGroup, column int32) readFunc {
		return func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.GetFirstDataPageHeader(ctx, rowGroup, column)
			return err
		}
	}
	dictionary := func(rowGroup, column int32) readFunc {
		return func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.ReadDictionaryPageValues(ctx, rowGroup, column)
			return err
		}
	}
	columnIndex := func(ctx context.Context, r *parquet.ColumnReader) error {
		_, err := r.ReadColumnIndex(ctx, 1, name)
		return err
	}
	offsetIndex := func(ctx context.Context, r *parquet.ColumnReader) error {
		_, err := r.ReadOffsetIndex(ctx, 1, name)
		return err
	}
	bloomCheck := func(ctx context.Context, r *parquet.ColumnReader) error {
		_, err := r.BloomFilterCheck(ctx, 1, leafAt(r.Schema(), name), "name-1")
		return err
	}
	bloomSize := func(ctx context.Context, r *parquet.ColumnReader) error {
		_, err := r.BloomFilterSize(ctx, 1, leafAt(r.Schema(), name))
		return err
	}
	footer := func(change func(*format.FileMetaData)) func(*testing.T) ([]byte, int64) {
		return func(t *testing.T) ([]byte, int64) { return withFooter(t, valid, change), 0 }
	}
	chunk := func(rowGroup, column int, change func(*format.ColumnMetaData)) func(*testing.T) ([]byte, int64) {
		return footer(func(footer *format.FileMetaData) { change(footer.RowGroups[rowGroup].Columns[column].MetaData) })
	}
	page := func(rowGroup, column, page int32, change func(*format.PageHeader, []byte) []byte) func(*testing.T) ([]byte, int64) {
		return func(t *testing.T) ([]byte, int64) { return withPage(t, valid, rowGroup, column, page, change) }
	}
	header := func(change func(*format.PageHeader)) func(*format.PageHeader, []byte) []byte {
		return func(header *format.PageHeader, body []byte) []byte {
			header.Crc = nil
			change(header)
			return body
		}
	}
	stored := func(body []byte) func(*format.PageHeader, []byte) []byte {
		return func(header *format.PageHeader, _ []byte) []byte {
			header.Crc, header.CompressedPageSize = nil, int32(len(body))
			return body
		}
	}
	raw := func(data []byte) func(*testing.T) ([]byte, int64) {
		return func(*testing.T) ([]byte, int64) { return data, 0 }
	}
	inFooter := func(int64) error { return &parquet.FooterError{} }
	inChunk := func(rowGroup int32, column int) func(int64) error {
		return func(int64) error { return &parquet.ColumnChunkError{Column: paths[column], RowGroup: rowGroup} }
	}
	inPage := func(rowGroup int32, column int) func(int64) error {
		return func(offset int64) error {
			return &parquet.PageError{Column: paths[column], RowGroup: rowGroup, Offset: offset}
		}
	}
	inIndex := func(int64) error { return &parquet.IndexError{Column: paths[name], RowGroup: 1} }

	for title, tc := range map[string]struct {
		file    func(*testing.T) ([]byte, int64) // and where its broken page starts
		reads   map[string]readFunc
		want    func(offset int64) error
		message string // follows the place, which the message always starts with
		opts    []parquet.ReaderOption
	}{
		"file too short":     {file: raw([]byte("PAR1")), reads: map[string]readFunc{"open": open}, want: inFooter, message: "file too short for a footer: 4 bytes"},
		"no magic":           {file: raw([]byte("not-parquet-data")), reads: map[string]readFunc{"open": open}, want: inFooter, message: "footer length"},
		"footer cut short":   {file: raw(append(bytes.Clone(valid[size-20:size-8]), valid[size-8:]...)), reads: map[string]readFunc{"open": open}, want: inFooter, message: "footer length"},
		"footer not decoded": {file: raw([]byte("PAR1\xff\xff\xff\xff\x04\x00\x00\x00PAR1")), reads: map[string]readFunc{"open": open}, want: inFooter, message: "read footer"},
		"schema tree": {
			file: footer(func(f *format.FileMetaData) { *f.Schema[0].NumChildren = 9 }), reads: map[string]readFunc{"open": open},
			want: inFooter, message: "validate footer schema",
		},
		"negative file rows": {
			file: footer(func(f *format.FileMetaData) { f.NumRows = -1 }), reads: map[string]readFunc{"open": open},
			want: inFooter, message: "num_rows -1 is negative",
		},
		"negative row group rows": {
			file: footer(func(f *format.FileMetaData) { f.RowGroups[1].NumRows = -1 }), reads: map[string]readFunc{"open": open},
			want: inFooter, message: "row group 1: num_rows -1 is negative",
		},
		"negative chunk values": {
			file: chunk(1, name, func(m *format.ColumnMetaData) { m.NumValues = -1 }), reads: map[string]readFunc{"open": open},
			want: inFooter, message: "column item.name, row group 1: num_values -1 is negative",
		},
		"missing chunk": {
			file:  footer(func(f *format.FileMetaData) { f.RowGroups[1].Columns = f.RowGroups[1].Columns[:2] }),
			reads: map[string]readFunc{"read": readColumn(id), "skip": skipColumn(id, 2*brokenFileRows)},
			want:  inChunk(1, id), message: "row group has 2 column chunks for 3 leaf columns",
		},
		"chunk without metadata": {
			file:  footer(func(f *format.FileMetaData) { f.RowGroups[1].Columns[name].MetaData = nil }),
			reads: map[string]readFunc{"read": readColumn(name), "headers": allHeaders(1, name), "first header": firstHeader(1, name), "dictionary": dictionary(1, name), "bloom": bloomCheck},
			want:  inChunk(1, name), message: "no metadata",
		},
		"negative chunk offset": {
			file:  chunk(1, id, func(m *format.ColumnMetaData) { m.DataPageOffset = -5 }),
			reads: map[string]readFunc{"read": readColumn(id), "headers": allHeaders(1, id), "first header": firstHeader(1, id)},
			want:  inChunk(1, id),
		},
		"negative chunk size": {
			file:  chunk(1, name, func(m *format.ColumnMetaData) { m.TotalCompressedSize = -5 }),
			reads: map[string]readFunc{"read": readColumn(name), "headers": allHeaders(1, name), "dictionary": dictionary(1, name)},
			want:  inChunk(1, name),
		},
		"no values left in the chunk": {
			file:  chunk(1, id, func(m *format.ColumnMetaData) { m.NumValues++ }),
			reads: map[string]readFunc{"read": readColumn(id), "skip": skipColumn(id, 2*brokenFileRows+1), "headers": allHeaders(1, id)},
			want:  inChunk(1, id),
		},
		"dictionary past the chunk": {
			file:  chunk(1, name, func(m *format.ColumnMetaData) { *m.DictionaryPageOffset = m.DataPageOffset + m.TotalCompressedSize }),
			reads: map[string]readFunc{"dictionary": dictionary(1, name)}, want: inChunk(1, name),
		},
		"page header not decoded": {
			file: func(t *testing.T) ([]byte, int64) {
				const offset = 0 // the file's magic, not a page
				data, _ := chunk(1, id, func(m *format.ColumnMetaData) { m.DataPageOffset = offset })(t)
				return data, offset
			},
			reads: map[string]readFunc{"read": readColumn(id), "headers": allHeaders(1, id), "first header": firstHeader(1, id)}, want: inPage(1, id), message: "read page header",
		},
		"negative page values": {
			file:  page(1, id, 1, header(func(h *format.PageHeader) { h.DataPageHeader.NumValues = -1 })),
			reads: map[string]readFunc{"read": readColumn(id), "headers": allHeaders(1, id)}, want: inPage(1, id), message: "negative page value count -1",
		},
		"too many page values": {
			file:  page(1, id, 1, header(func(h *format.PageHeader) { h.DataPageHeader.NumValues = 99 })),
			reads: map[string]readFunc{"read": readColumn(id), "headers": allHeaders(1, id)}, want: inPage(1, id),
		},
		"negative page size": {
			file:  page(1, id, 1, header(func(h *format.PageHeader) { h.CompressedPageSize = -1 })),
			reads: map[string]readFunc{"read": readColumn(id), "headers": allHeaders(1, id)}, want: inPage(1, id), message: "negative compressed page size -1",
		},
		"negative dictionary size": {
			file:  page(1, name, 0, header(func(h *format.PageHeader) { h.CompressedPageSize = -1 })),
			reads: map[string]readFunc{"read": readColumn(name), "dictionary": dictionary(1, name)}, want: inPage(1, name), message: "negative compressed page size -1",
		},
		"negative decoded page size": {
			file:  page(1, id, 1, header(func(h *format.PageHeader) { h.UncompressedPageSize = -1 })),
			reads: map[string]readFunc{"read": readColumn(id)}, want: inPage(1, id),
		},
		"no data page header": {
			file:  page(1, id, 0, header(func(h *format.PageHeader) { h.DataPageHeader = nil })),
			reads: map[string]readFunc{"read": readColumn(id), "first header": firstHeader(1, id)}, want: inPage(1, id), message: "data page missing DataPageHeader",
		},
		"level encoding": {
			file:  page(1, score, 1, header(func(h *format.PageHeader) { h.DataPageHeader.DefinitionLevelEncoding = format.Encoding_PLAIN })),
			reads: map[string]readFunc{"read": readColumn(score)}, want: inPage(1, score), message: "invalid level encoding: PLAIN",
		},
		"encoding of another type": {
			file:  page(1, score, 1, header(func(h *format.PageHeader) { h.DataPageHeader.Encoding = format.Encoding_RLE })),
			reads: map[string]readFunc{"read": readColumn(score)}, want: inPage(1, score), message: "RLE requires BOOLEAN, INT32 or INT64, not FLOAT",
		},
		"no dictionary": {
			file:  page(1, id, 0, header(func(h *format.PageHeader) { h.DataPageHeader.Encoding = format.Encoding_RLE_DICTIONARY })),
			reads: map[string]readFunc{"read": readColumn(id)}, want: inPage(1, id),
		},
		"dictionary encoding": {
			file:  page(1, name, 0, header(func(h *format.PageHeader) { h.DictionaryPageHeader.Encoding = format.Encoding_RLE_DICTIONARY })),
			reads: map[string]readFunc{"read": readColumn(name), "skip": skipColumn(name, 2*brokenFileRows-1), "dictionary": dictionary(1, name)},
			want:  inPage(1, name), message: "invalid dictionary page encoding: RLE_DICTIONARY",
		},
		"compressed data": {
			file:  page(1, id, 1, stored([]byte("not snappy"))),
			reads: map[string]readFunc{"read": readColumn(id), "skip": skipColumn(id, 2*brokenFileRows-1)}, want: inPage(1, id), message: "uncompress SNAPPY",
		},
		"compressed dictionary": {
			file:  page(1, name, 0, stored([]byte("not snappy"))),
			reads: map[string]readFunc{"read": readColumn(name), "dictionary": dictionary(1, name)}, want: inPage(1, name), message: "uncompress SNAPPY",
		},
		"checksum": {
			file: page(1, id, 1, func(h *format.PageHeader, body []byte) []byte {
				*h.Crc++
				return body
			}),
			reads: map[string]readFunc{"read": readColumn(id)}, message: "CRC validation failed",
			want: func(offset int64) error {
				return &parquet.ChecksumError{Column: paths[id], RowGroup: 1, Offset: offset}
			},
		},
		"dictionary checksum": {
			file: page(1, name, 0, func(h *format.PageHeader, body []byte) []byte {
				*h.Crc++
				return body
			}),
			reads: map[string]readFunc{"read": readColumn(name), "dictionary": dictionary(1, name)}, message: "CRC validation failed",
			want: func(offset int64) error {
				return &parquet.ChecksumError{Column: paths[name], RowGroup: 1, Offset: offset}
			},
		},
		"column index past the file": {
			file:  footer(func(f *format.FileMetaData) { *f.RowGroups[1].Columns[name].ColumnIndexOffset = size }),
			reads: map[string]readFunc{"read": columnIndex}, want: inIndex, message: "read column index",
		},
		"column index not decoded": {
			file:  footer(func(f *format.FileMetaData) { *f.RowGroups[1].Columns[name].ColumnIndexOffset = 0 }),
			reads: map[string]readFunc{"read": columnIndex}, want: inIndex, message: "read column index",
		},
		"negative offset index length": {
			file:  footer(func(f *format.FileMetaData) { *f.RowGroups[1].Columns[name].OffsetIndexLength = -1 }),
			reads: map[string]readFunc{"read": offsetIndex}, want: inIndex, message: "read offset index",
		},
		"offset index not decoded": {
			file:  footer(func(f *format.FileMetaData) { *f.RowGroups[1].Columns[name].OffsetIndexOffset = 0 }),
			reads: map[string]readFunc{"read": offsetIndex}, want: inIndex, message: "read offset index",
		},
		"bloom filter past the file": {
			file:  chunk(1, name, func(m *format.ColumnMetaData) { *m.BloomFilterOffset = size * 2 }),
			reads: map[string]readFunc{"check": bloomCheck, "size": bloomSize}, want: inIndex, message: "read bloom filter",
		},
		"bloom filter not decoded": {
			file:  chunk(1, name, func(m *format.ColumnMetaData) { *m.BloomFilterOffset = 0 }),
			reads: map[string]readFunc{"check": bloomCheck, "size": bloomSize}, want: inIndex, message: "read bloom filter",
		},
		"text": {
			file: func(t *testing.T) ([]byte, int64) {
				return bytes.ReplaceAll(writeBrokenFileRows(t, parquet.WithWriteCRC(false), parquet.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED)), []byte("name-1"), []byte("name-\xff")), 0
			},
			reads: map[string]readFunc{"read": readColumn(name), "dictionary": dictionary(1, name)}, opts: []parquet.ReaderOption{parquet.WithEnforceUTF8(true)},
			want: func(int64) error { return &parquet.TextError{Column: paths[name]} }, message: "invalid UTF-8",
		},
	} {
		t.Run(title, func(t *testing.T) {
			data, offset := tc.file(t)
			check := func(t *testing.T, err, want error) {
				t.Helper()
				require.ErrorIs(t, err, parquet.ErrInvalidFile)
				require.NotErrorIs(t, err, io.EOF)
				require.NotErrorIs(t, err, parquet.ErrSchemaMismatch)
				require.Equal(t, []error{want}, formatErrorParts(err), "%v", err)
				require.ErrorContains(t, err, tc.message)
				switch want := want.(type) {
				case *parquet.ColumnChunkError:
					require.ErrorContains(t, err, fmt.Sprintf("column %s, row group %d: ", want.Column, want.RowGroup))
				case *parquet.PageError:
					require.ErrorContains(t, err, fmt.Sprintf("column %s, row group %d, page at offset %d: ", want.Column, want.RowGroup, want.Offset))
				case *parquet.ChecksumError:
					require.ErrorContains(t, err, fmt.Sprintf("column %s, row group %d, page at offset %d: ", want.Column, want.RowGroup, want.Offset))
				case *parquet.IndexError:
					require.ErrorContains(t, err, fmt.Sprintf("column %s, row group %d: ", want.Column, want.RowGroup))
				case *parquet.TextError:
					require.ErrorContains(t, err, fmt.Sprintf("column %s: ", want.Column))
				}
			}
			for method, read := range tc.reads {
				t.Run(method, func(t *testing.T) {
					check(t, readBrokenFile(t, bytes.NewReader(data), int64(len(data)), read, tc.opts...), tc.want(offset))
				})
			}
			if _, isIndex := tc.want(offset).(*parquet.IndexError); !isIndex && tc.reads["read"] != nil {
				t.Run("rows", func(t *testing.T) {
					err, want := readAllRows(t.Context(), bytes.NewReader(data), int64(len(data)), tc.opts...), tc.want(offset)
					if title == "missing chunk" {
						// Every column fails on it, and which one is read first varies.
						var chunk *parquet.ColumnChunkError
						require.ErrorAs(t, err, &chunk)
						want = &parquet.ColumnChunkError{Column: chunk.Column, RowGroup: 1}
					}
					check(t, err, want)
				})
			}
		})
	}
}

// TestFormatErrors_UnequalRows covers the one error that cannot tell which row group is at fault.
func TestFormatErrors_UnequalRows(t *testing.T) {
	ctx := t.Context()
	valid := writeBrokenFileRows(t)
	r, err := parquet.NewColumnReader(ctx, bytes.NewReader(valid), int64(len(valid)))
	require.NoError(t, err)
	page, err := r.GetFirstDataPageHeader(ctx, 1, 0)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Less(t, page.NumValues, int32(brokenFileRows))

	data := withFooter(t, valid, func(footer *format.FileMetaData) {
		footer.RowGroups[1].Columns[0].MetaData.NumValues = int64(page.NumValues) // leaves the later pages out
	})
	err = readAllRows(ctx, bytes.NewReader(data), int64(len(data)))
	var chunk *parquet.ColumnChunkError
	require.ErrorAs(t, err, &chunk)
	require.EqualValues(t, -1, chunk.RowGroup)
	require.ErrorIs(t, err, parquet.ErrInvalidFile)
	require.ErrorContains(t, err, fmt.Sprintf("column %s: ", chunk.Column))
	require.ErrorContains(t, err, "rows where another column has")
}

// TestFormatErrors_IndexedSkip checks where a broken page is said to be when an offset index leads to it.
func TestFormatErrors_IndexedSkip(t *testing.T) {
	ctx := t.Context()
	valid := writeBrokenFileRows(t)
	for name, tc := range map[string]struct{ column, page int32 }{
		"data page":  {column: 0, page: 3},
		"dictionary": {column: 1, page: 0},
	} {
		t.Run(name, func(t *testing.T) {
			r, err := parquet.NewColumnReader(ctx, bytes.NewReader(valid), int64(len(valid)))
			require.NoError(t, err)
			pages, err := r.GetAllPageHeaders(ctx, 1, tc.column)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			require.Greater(t, len(pages), int(tc.page)+1)

			data := bytes.Clone(valid)
			data[pages[tc.page+1].Offset-1]++ // the last byte of the page
			r, err = parquet.NewColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			leaf := leafAt(r.Schema(), int64(tc.column))
			require.NoError(t, r.SkipColumnRows(ctx, leaf, brokenFileRows))
			skip := int64(1) // into the chunk, so that its first page is not simply read next
			for _, page := range pages[:tc.page] {
				skip += int64(page.NumValues)
			}
			err = r.SkipColumnRows(ctx, leaf, skip)
			if err == nil {
				_, _, _, err = r.ReadColumn(ctx, leaf, 1)
			}
			require.Equal(t, []error{&parquet.ChecksumError{Column: r.Schema().Columns()[tc.column], RowGroup: 1, Offset: pages[tc.page].Offset}}, formatErrorParts(err), "%v", err)
		})
	}
}

// TestFormatErrors_RenamedColumn checks that an error names the column by the schema that its call takes the column from.
func TestFormatErrors_RenamedColumn(t *testing.T) {
	type row struct {
		Item struct {
			Name string `parquet:"name=NAME, type=BYTE_ARRAY, convertedtype=UTF8"`
		} `parquet:"name=ITEM"`
	}
	ctx := t.Context()
	const name = 1
	// Every page and index of the column starts at the file's magic, which is none of them.
	data := withFooter(t, writeBrokenFileRows(t), func(f *format.FileMetaData) {
		chunk := f.RowGroups[0].Columns[name]
		chunk.MetaData.DictionaryPageOffset, chunk.MetaData.DataPageOffset = nil, 0
		*chunk.MetaData.BloomFilterOffset, *chunk.ColumnIndexOffset, *chunk.OffsetIndexOffset = 0, 0, 0
	})
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(data), int64(len(data)), parquet.WithCaseInsensitive(true))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	leaf := leafAt(r.Schema(), 0)

	inFile, inReader := parquet.ColumnPath{"item", "name"}, parquet.ColumnPath{"ITEM", "NAME"}
	for method, tc := range map[string]struct {
		read func() error
		want error
	}{
		"Read":             {func() error { _, err := r.Read(ctx, make([]row, 1)); return err }, &parquet.PageError{Column: inReader}},
		"BloomFilterCheck": {func() error { _, err := r.BloomFilterCheck(ctx, 0, leaf, "name-1"); return err }, &parquet.IndexError{Column: inReader}},
		"BloomFilterSize":  {func() error { _, err := r.BloomFilterSize(ctx, 0, leaf); return err }, &parquet.IndexError{Column: inReader}},

		"GetAllPageHeaders":        {func() error { _, err := r.GetAllPageHeaders(ctx, 0, name); return err }, &parquet.PageError{Column: inFile}},
		"GetFirstDataPageHeader":   {func() error { _, err := r.GetFirstDataPageHeader(ctx, 0, name); return err }, &parquet.PageError{Column: inFile}},
		"ReadDictionaryPageValues": {func() error { _, err := r.ReadDictionaryPageValues(ctx, 0, name); return err }, &parquet.PageError{Column: inFile}},
		"ReadColumnIndex":          {func() error { _, err := r.ReadColumnIndex(ctx, 0, name); return err }, &parquet.IndexError{Column: inFile}},
		"ReadOffsetIndex":          {func() error { _, err := r.ReadOffsetIndex(ctx, 0, name); return err }, &parquet.IndexError{Column: inFile}},
	} {
		t.Run(method, func(t *testing.T) {
			err := tc.read()
			require.Equal(t, []error{tc.want}, formatErrorParts(err), "%v", err)
		})
	}
}

// failingSource fails one of its reads with err.
type failingSource struct {
	io.ReaderAt
	failAt int
	err    error
	reads  int
}

func (s *failingSource) ReadAt(p []byte, off int64) (int, error) {
	s.reads++
	if s.reads-1 == s.failAt {
		return 0, s.err
	}
	return s.ReaderAt.ReadAt(p, off)
}

// failEachRead calls read again and again, each time failing the next of its reads of data with cause, and checks that the file is not blamed.
func failEachRead(t *testing.T, data []byte, cause, want error, read func(io.ReaderAt) error) {
	t.Helper()
	failed := 0
	for failAt := 0; ; failAt++ {
		src := &failingSource{ReaderAt: bytes.NewReader(data), failAt: failAt, err: cause}
		err := read(src)
		if src.reads <= failAt {
			require.NoError(t, err)
			break
		}
		if err == nil {
			continue // an offset index is only a hint, so a skip works without it
		}
		failed++
		require.ErrorIs(t, err, want)
		if cause != nil {
			require.ErrorContains(t, err, cause.Error())
		}
		require.NotErrorIs(t, err, parquet.ErrInvalidFile)
		require.NotErrorIs(t, err, io.EOF)
		require.Empty(t, formatErrorParts(err))
	}
	require.Positive(t, failed)
}

// TestFormatErrors_OtherCauses checks that a valid file is not reported as invalid when something else fails.
func TestFormatErrors_OtherCauses(t *testing.T) {
	const name = 1
	key := []byte("0123456789012345")
	plain := writeBrokenFileRows(t)
	encrypted := writeBrokenFileRows(t, parquet.WithFooterKey(key, []byte("kf")),
		parquet.WithColumnEncrypted(parquet.ColumnPath{"item", "name"}, parquet.ColumnKey(key, []byte("kc"))))
	reads := map[string]func(context.Context, io.ReaderAt, int64, ...parquet.ReaderOption) error{"rows": readAllRows}
	for method, read := range map[string]func(context.Context, *parquet.ColumnReader) error{
		"column": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, _, _, err := r.ReadColumn(ctx, leafAt(r.Schema(), name), 2*brokenFileRows)
			return err
		},
		"skip": func(ctx context.Context, r *parquet.ColumnReader) error {
			return r.SkipColumnRows(ctx, leafAt(r.Schema(), name), brokenFileRows+7)
		},
		"headers": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.GetAllPageHeaders(ctx, 1, name)
			return err
		},
		"first header": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.GetFirstDataPageHeader(ctx, 1, name)
			return err
		},
		"dictionary": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.ReadDictionaryPageValues(ctx, 1, name)
			return err
		},
		"footer size": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.GetFooterSize(ctx)
			return err
		},
		"column index": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.ReadColumnIndex(ctx, 1, name)
			return err
		},
		"offset index": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.ReadOffsetIndex(ctx, 1, name)
			return err
		},
		"bloom filter": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.BloomFilterCheck(ctx, 1, leafAt(r.Schema(), name), "name-1")
			return err
		},
		"bloom filter size": func(ctx context.Context, r *parquet.ColumnReader) error {
			_, err := r.BloomFilterSize(ctx, 1, leafAt(r.Schema(), name))
			return err
		},
	} {
		reads[method] = func(_ context.Context, data io.ReaderAt, size int64, opts ...parquet.ReaderOption) error {
			return readBrokenFile(t, data, size, read, opts...)
		}
	}
	// Without prefetching, every read of the file goes to the source on its own.
	unbuffered := []parquet.ReaderOption{parquet.WithNP(1), parquet.WithTailPrefetchSize(-1), parquet.WithReadCoalesceGap(-1)}
	withKeys := append([]parquet.ReaderOption{parquet.WithFooterKey(key), parquet.WithColumnKey(parquet.ColumnPath{"item", "name"}, key)}, unbuffered...)

	lost := errors.New("connection lost")
	for method, read := range reads {
		for source, tc := range map[string]struct {
			data []byte
			opts []parquet.ReaderOption
		}{
			"plain": {plain, unbuffered}, "prefetched": {plain, []parquet.ReaderOption{parquet.WithNP(1)}}, "encrypted": {encrypted, withKeys},
		} {
			for cause, failure := range map[string]struct{ err, want error }{
				"error":                  {lost, lost},
				"cut short":              {io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
				"wrapped EOF":            {fmt.Errorf("get range: %w", io.EOF), io.ErrUnexpectedEOF},
				"cancelled":              {fmt.Errorf("get range: %w", context.Canceled), context.Canceled},
				"no progress":            {nil, io.ErrNoProgress},
				"cancelled, wrapped EOF": {errors.Join(context.Canceled, io.EOF), context.Canceled},
			} {
				t.Run(method+"/"+source+"/"+cause, func(t *testing.T) {
					failEachRead(t, tc.data, failure.err, failure.want, func(src io.ReaderAt) error {
						return read(t.Context(), src, int64(len(tc.data)), tc.opts...)
					})
				})
			}
		}
	}

	type deltaRow struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8, encoding=DELTA_BYTE_ARRAY"`
	}
	var delta bytes.Buffer
	w, err := parquet.NewWriter[deltaRow](t.Context(), &delta)
	require.NoError(t, err)
	require.NoError(t, w.Write(t.Context(), deltaRow{"long enough"}))
	require.NoError(t, w.Close())
	unknownEncoding, _ := withPage(t, plain, 1, 0, 1, func(h *format.PageHeader, body []byte) []byte {
		h.DataPageHeader.Encoding = format.Encoding(99)
		return body
	})
	unknownLevels, _ := withPage(t, plain, 1, 2, 1, func(h *format.PageHeader, body []byte) []byte {
		h.DataPageHeader.DefinitionLevelEncoding = format.Encoding(99)
		return body
	})
	unknownDictionary, _ := withPage(t, plain, 1, name, 0, func(h *format.PageHeader, body []byte) []byte {
		h.DictionaryPageHeader.Encoding = format.Encoding(99)
		return body
	})
	external := withFooter(t, plain, func(f *format.FileMetaData) {
		path := "part-1.parquet"
		f.RowGroups[1].Columns[name].FilePath = &path
	})
	for method, read := range reads {
		if method == "footer size" {
			continue
		}
		t.Run("chunk in another file/"+method, func(t *testing.T) {
			err := read(t.Context(), bytes.NewReader(external), int64(len(external)))
			require.ErrorIs(t, err, parquet.ErrUnsupported)
			require.ErrorContains(t, err, `external column chunk "part-1.parquet" is not supported`)
			require.NotErrorIs(t, err, parquet.ErrInvalidFile)
		})
	}
	denied := errors.New("access denied")
	retriever := parquet.WithKeyRetriever(func(context.Context, []byte) ([]byte, error) { return nil, denied })
	for cause, tc := range map[string]struct {
		data   []byte
		opts   []parquet.ReaderOption
		method string
		want   error
		text   string
	}{
		"page size limit":            {data: plain, opts: []parquet.ReaderOption{parquet.WithMaxPageSize(1)}, method: "rows", text: "WithMaxPageSize"},
		"page size limit, encrypted": {data: encrypted, opts: append([]parquet.ReaderOption{parquet.WithMaxPageSize(1)}, withKeys...), method: "headers", text: "WithMaxPageSize"},
		"dictionary size limit":      {data: plain, opts: []parquet.ReaderOption{parquet.WithMaxPageSize(1)}, method: "dictionary", text: "WithMaxPageSize"},
		"decompressed size limit":    {data: plain, opts: []parquet.ReaderOption{parquet.WithMaxDecompressedSize(1)}, method: "rows", text: "WithMaxDecompressedSize"},
		"decoded batch limit":        {data: delta.Bytes(), opts: []parquet.ReaderOption{parquet.WithMaxDecodedBatchBytes(1)}, method: "rows", text: "WithMaxDecodedBatchBytes"},
		"footer key missing":         {data: encrypted, method: "rows", want: parquet.ErrMissingKey},
		"column key missing":         {data: encrypted, opts: []parquet.ReaderOption{parquet.WithFooterKey(key)}, method: "rows", want: parquet.ErrMissingKey},
		"wrong footer key":           {data: encrypted, opts: []parquet.ReaderOption{parquet.WithFooterKey([]byte("9999999999999999"))}, method: "rows", want: parquet.ErrDecryption},
		"footer key not retrieved":   {data: encrypted, opts: []parquet.ReaderOption{retriever}, method: "rows", want: denied},
		"column key not retrieved":   {data: encrypted, opts: []parquet.ReaderOption{parquet.WithFooterKey(key), retriever}, method: "headers", want: denied},
		"unknown codec": {
			data:   withFooter(t, plain, func(f *format.FileMetaData) { f.RowGroups[1].Columns[name].MetaData.Codec = 99 }),
			method: "rows", want: parquet.ErrUnsupported,
		},
		"unknown encoding":                       {data: unknownEncoding, method: "rows", want: parquet.ErrUnsupported},
		"unknown level encoding":                 {data: unknownLevels, method: "rows", want: parquet.ErrUnsupported},
		"unknown dictionary encoding":            {data: unknownDictionary, method: "rows", want: parquet.ErrUnsupported},
		"unknown dictionary encoding, skipped":   {data: unknownDictionary, method: "skip", want: parquet.ErrUnsupported},
		"unknown dictionary encoding, inspected": {data: unknownDictionary, method: "dictionary", want: parquet.ErrUnsupported},
	} {
		t.Run(cause, func(t *testing.T) {
			err := reads[tc.method](t.Context(), bytes.NewReader(tc.data), int64(len(tc.data)), tc.opts...)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
			require.ErrorContains(t, err, tc.text)
			require.NotErrorIs(t, err, parquet.ErrInvalidFile)
			require.Empty(t, formatErrorParts(err))
		})
	}
}
