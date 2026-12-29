package reader

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/writer"
)

func TestChunkRef(t *testing.T) {
	column := columnpath.Path{"a", "b"}
	chunk := chunkRef{column: column, rowGroup: 2}
	cause := errors.New("broken")
	checksum := perr.Errorf(layout.ErrChecksum, "mismatch")
	inPage := func(err error) error { return chunk.pageError(9, err) }

	for name, tc := range map[string]struct {
		wrap func(error) error
		err  error
		want error
	}{
		"chunk":    {chunk.chunkError, cause, &perr.ColumnChunkError{Column: column, RowGroup: 2, Err: cause}},
		"page":     {inPage, cause, &perr.PageError{Column: column, RowGroup: 2, Offset: 9, Err: cause}},
		"checksum": {inPage, checksum, &perr.ChecksumError{Column: column, RowGroup: 2, Offset: 9, Err: checksum}},
		"index":    {chunk.indexError, cause, &perr.IndexError{Column: column, RowGroup: 2, Err: cause}},
		"footer":   {footerError, cause, &perr.FooterError{Err: cause}},
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, tc.wrap(nil))
			got := tc.wrap(tc.err)
			require.Equal(t, tc.want, got)
			require.ErrorIs(t, got, perr.ErrInvalidFile)

			// Neither a part already named nor a failure outside the file is renamed.
			require.Equal(t, got, chunk.chunkError(got))
			outside := perr.Wrap(perr.ErrExternal, io.ErrUnexpectedEOF)
			require.Equal(t, outside, tc.wrap(outside))
		})
	}
}

func TestFileColumnPath(t *testing.T) {
	file := leafSchemaHandler(schema.Tag{}, schema.Tag{InName: "A", ExName: "a"})
	stored := &format.ColumnChunk{MetaData: &format.ColumnMetaData{PathInSchema: []string{"stored"}}}
	hidden := &format.ColumnChunk{
		CryptoMetadata:          &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"hidden"}}},
		EncryptedColumnMetadata: []byte{1},
	}
	chunks := []*format.ColumnChunk{stored, stored, hidden, {}, nil}
	for i, want := range []columnpath.Path{{"a"}, {"stored"}, {"hidden"}, nil, nil} {
		require.Equal(t, want, fileColumnPath(file, chunks, i), "chunk %d", i)
	}
	require.Equal(t, columnpath.Path{"stored"}, fileColumnPath(nil, chunks, 0))
}

func TestWithColumn(t *testing.T) {
	cbt := &ColumnBufferType{SchemaHandler: leafSchemaHandler(schema.Tag{}, schema.Tag{InName: "A", ExName: "a"}), index: 1, RowGroupIndex: 1}
	cause := errors.New("connection lost")
	require.EqualError(t, cbt.withColumn(cause), "column a: connection lost")
	require.ErrorIs(t, cbt.withColumn(cause), cause)

	named := fmt.Errorf("read rows: %w", cbt.chunkError(cause))
	require.EqualError(t, cbt.withColumn(named), "read rows: column a, row group 0: connection lost")
}

// TestPageOffset checks the recorded page starts against those page inspection finds, for pages below and above the read buffer's size.
func TestPageOffset(t *testing.T) {
	type row struct {
		Data []byte `parquet:"name=data, type=BYTE_ARRAY, encoding=PLAIN"`
	}
	ctx := t.Context()
	for _, size := range []int{10, 1000, 4096, 5000, 70000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			var buf bytes.Buffer
			w, err := writer.NewParquetWriter(ctx, &buf, new(row), writer.WithPageSize(1), writer.WithCompressionCodec(format.CompressionCodec_UNCOMPRESSED))
			require.NoError(t, err)
			const pages = 20
			for i := range pages {
				require.NoError(t, w.Write(ctx, row{bytes.Repeat([]byte("x"), size+i)}))
			}
			require.NoError(t, w.WriteStop(ctx))
			pr, err := NewParquetColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			headers, err := pr.GetAllPageHeaders(ctx, 0, 0)
			require.NoError(t, err)
			require.Len(t, headers, pages)

			cbt, err := pr.newColumnBuffer(0)
			require.NoError(t, err)
			for i, header := range headers {
				if i%3 == 0 {
					require.False(t, cbt.emptyChunkAtCursor()) // peeks at the next page
				}
				require.NoError(t, cbt.ReadPage())
				require.Equal(t, header.Offset, cbt.pageOffset, "page %d", i)
			}
		})
	}
}

// TestNilColumnChunk covers a footer changed in code, as a decoded one has no nil chunk.
func TestNilColumnChunk(t *testing.T) {
	type row struct {
		A int64 `parquet:"name=a, type=INT64"`
		B int64 `parquet:"name=b, type=INT64, bloomfilter=true"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := writer.NewParquetWriter(ctx, &buf, new(row))
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{1, 2}))
	require.NoError(t, w.WriteStop(ctx))
	pr, err := NewParquetColumnReader(ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	pr.Footer.RowGroups[0].Columns[1] = nil
	const chunk, leaf = 1, 2

	for method, read := range map[string]func() error{
		"ReadColumn":               func() error { _, _, _, err := pr.ReadColumn(ctx, leaf, 1); return err },
		"SkipColumnRows":           func() error { return pr.SkipColumnRows(ctx, leaf, 1) },
		"BloomFilterCheck":         func() error { _, err := pr.BloomFilterCheck(ctx, 0, leaf, int64(2)); return err },
		"BloomFilterSize":          func() error { _, err := pr.BloomFilterSize(ctx, 0, leaf); return err },
		"GetAllPageHeaders":        func() error { _, err := pr.GetAllPageHeaders(ctx, 0, chunk); return err },
		"GetFirstDataPageHeader":   func() error { _, err := pr.GetFirstDataPageHeader(ctx, 0, chunk); return err },
		"ReadDictionaryPageValues": func() error { _, err := pr.ReadDictionaryPageValues(ctx, 0, chunk); return err },
		"ReadColumnIndex":          func() error { _, err := pr.ReadColumnIndex(ctx, 0, chunk); return err },
		"ReadOffsetIndex":          func() error { _, err := pr.ReadOffsetIndex(ctx, 0, chunk); return err },
	} {
		t.Run(method, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = read() })
			var broken *perr.ColumnChunkError
			require.ErrorAs(t, err, &broken)
			require.EqualError(t, broken, "column b, row group 0: column chunk has no metadata")
		})
	}
}
