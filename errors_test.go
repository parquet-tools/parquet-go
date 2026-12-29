package parquet_test

import (
	"bytes"
	"context"
	"testing"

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
