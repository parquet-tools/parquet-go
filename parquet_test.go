package parquet_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go"
	"github.com/parquet-tools/parquet-go/format"
)

type testRow struct {
	ID   int64  `parquet:"name=id, type=INT64"`
	Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
}

func TestRootReaderAndWriterWrappers(t *testing.T) {
	ctx := context.Background()

	// Exercise Writer and all WriterOptions.
	bf := &bytes.Buffer{}
	key := []byte("0123456789012345")
	kr := func(context.Context, []byte) ([]byte, error) { return key, nil }

	pw, err := parquet.NewWriter[testRow](
		ctx, bf,
		nil,
		parquet.WithNP(2),
		parquet.WithPageSize(1024),
		parquet.WithRowGroupSize(1024*1024),
		parquet.WithMaxDictionarySize(1024),
		parquet.WithBinaryMinMaxTruncateLength(32),
		parquet.WithCompressionCodec(format.CompressionCodec_GZIP),
		parquet.WithCompressionLevel(format.CompressionCodec_GZIP, 1),
		parquet.WithDataPageVersion(1),
		parquet.WithWriteCRC(true),
		parquet.WithEnforceUTF8(true),
		parquet.WithValueMode(parquet.ValueModeInterpreted),
		parquet.WithSortingColumns(&format.SortingColumn{ColumnIdx: 0}),
	)
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, testRow{ID: 1, Name: "alice"}))
	require.NoError(t, pw.CloseContext(ctx))

	// Exercise encryption options via NewWriter.
	var encBuf bytes.Buffer
	epw, err := parquet.NewWriter[testRow](
		ctx, &encBuf,
		parquet.WithEncryption(parquet.EncryptionConfig{FooterKey: key}),
		parquet.WithFooterKey(key, []byte("kf")),
		parquet.WithFooterKeyMetadata([]byte("kf")),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithAADFileUnique([]byte("123456789012")),
		parquet.WithSupplyAADPrefix(true),
		parquet.WithPlaintextFooter(false),
		parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMV1),
		parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnFooterKey()),
	)
	require.NoError(t, err)
	require.NoError(t, epw.Write(ctx, testRow{ID: 2, Name: "secret"}))
	require.NoError(t, epw.CloseContext(ctx))

	// Exercise Reader and all ReaderOptions.
	pr, err := parquet.NewReader[testRow](
		ctx, bytes.NewReader(bf.Bytes()), int64(len(bf.Bytes())),
		nil,
		parquet.WithNP(2),
		parquet.WithByteSlices(false),
		parquet.WithCRCMode(parquet.CRCStrict),
		parquet.WithCaseInsensitive(true),
		parquet.WithMaxPageSize(1<<20),
		parquet.WithMaxDecompressedSize(1<<20),
		parquet.WithMaxDecodedBatchBytes(1<<20),
		parquet.WithRequireEncryption(false),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.CloseContext(ctx)) }()

	rows := make([]testRow, 1)
	n, err := pr.Read(ctx, rows)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, []testRow{{ID: 1, Name: "alice"}}, rows)

	// Encrypted read exercising WithFooterKey, WithKeyRetriever, WithAADPrefix, WithColumnKey.
	epr, err := parquet.NewReader[testRow](
		ctx, bytes.NewReader(encBuf.Bytes()), int64(len(encBuf.Bytes())),
		parquet.WithFooterKey(key),
		parquet.WithKeyRetriever(nil),
		parquet.WithKeyRetriever(kr),
		parquet.WithAADPrefix([]byte("aad")),
		parquet.WithColumnKey(parquet.ColumnPath{"name"}, key),
		parquet.WithRequireEncryption(true),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, epr.CloseContext(ctx)) }()
	encRows := make([]testRow, 1)
	n, err = epr.Read(ctx, encRows)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, []testRow{{ID: 2, Name: "secret"}}, encRows)

	// Column reader wrapper.
	cr, err := parquet.NewColumnReader(ctx, bytes.NewReader(bf.Bytes()), int64(len(bf.Bytes())), parquet.WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, cr.CloseContext(ctx)) }()
	vals, _, _, err := cr.ReadColumn(ctx, leafAt(cr.Schema(), 0), 1)
	require.NoError(t, err)
	require.Equal(t, []any{int64(1)}, vals)

	// ConvertToJSONFriendly wrapper.
	converted, err := parquet.ConvertToJSONFriendly(
		rows, pr.Schema(),
		nil,
		parquet.WithGeospatialConfig(parquet.NewGeospatialConfig()),
		parquet.WithEnforceUTF8(true),
	)
	require.NoError(t, err)
	require.NotNil(t, converted)
}

func TestRootTypesWrappers(t *testing.T) {
	cfg := parquet.NewValueConfig(
		nil,
		parquet.WithValueMode(parquet.ValueModeRaw),
		parquet.WithGeospatialConfig(parquet.DefaultGeospatialConfig()),
		parquet.WithEnforceUTF8(true),
	)
	require.Equal(t, parquet.ValueModeRaw, cfg.Mode)

	pType := format.Type_BYTE_ARRAY
	cType := format.ConvertedType_UTF8
	se := &format.SchemaElement{Name: "s", Type: &pType, ConvertedType: &cType}
	got, err := parquet.ConvertValue("hi", se, parquet.WithValueMode(parquet.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, "hi", got)

	iType := format.Type_INT32
	v, err := parquet.StrToParquetTypeWithLogical("42", &iType, nil, nil, 0, 0, parquet.WithValueMode(parquet.ValueModeInterpreted))
	require.NoError(t, err)
	require.Equal(t, int32(42), v)

	now := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	rawINT96 := parquet.TimeToINT96(now)
	decoded, err := parquet.DecodeINT96(rawINT96)
	require.NoError(t, err)
	require.True(t, decoded.Equal(now))

	decimalText, err := parquet.FormatDecimalBytes([]byte{0x7b}, 4, 2)
	require.NoError(t, err)
	require.Equal(t, "1.23", decimalText)
	intervalText, err := parquet.FormatInterval(make([]byte, 12))
	require.NoError(t, err)
	require.Equal(t, "0.000 sec", intervalText)
}

func TestPlatformSizedIntegerRowFields(t *testing.T) {
	type fixed struct {
		ID int64 `parquet:"name=id, type=INT64"`
	}
	type native struct {
		ID int `parquet:"name=id, type=INT64"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	_, err := parquet.NewWriter[native](ctx, &buf)
	require.ErrorContains(t, err, "fixed-width integer")

	w, err := parquet.NewWriter[any](ctx, &buf, parquet.WithSchema(new(fixed)))
	require.NoError(t, err)
	require.ErrorContains(t, w.Write(ctx, native{ID: 1}), "fixed-width integer")
	require.NoError(t, w.Write(ctx, fixed{ID: 1}))
	require.NoError(t, w.Close())

	src := bytes.NewReader(buf.Bytes())
	_, err = parquet.NewReader[native](ctx, src, src.Size())
	require.ErrorContains(t, err, "fixed-width integer")
	r, err := parquet.NewReader[native](ctx, src, src.Size(), parquet.WithSchema(new(fixed)))
	require.NoError(t, err)
	_, err = r.Read(ctx, make([]native, 1))
	require.ErrorContains(t, err, "fixed-width integer")
	require.NoError(t, r.Close())
}

func TestRejectBinaryStringFields(t *testing.T) {
	type named string
	type binaryRow struct {
		V []byte `parquet:"name=v,type=BYTE_ARRAY"`
	}
	type stringRow struct {
		V string `parquet:"name=v,type=BYTE_ARRAY"`
	}
	type textRow struct {
		V string `parquet:"name=v,type=BYTE_ARRAY,convertedtype=UTF8"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[binaryRow](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, binaryRow{[]byte("abc")}))
	require.NoError(t, w.Close())
	for _, tc := range []struct {
		name string
		obj  any
	}{
		{"raw", new(stringRow)},
		{"fixed", new(struct {
			V *named `parquet:"name=v,type=FIXED_LEN_BYTE_ARRAY,length=3"`
		})},
		{"int96", new(struct {
			V string `parquet:"name=v,type=INT96"`
		})},
		{"bson", new(struct {
			V string `parquet:"name=v,type=BYTE_ARRAY,logicaltype=BSON"`
		})},
		{"list", new(struct {
			V []string `parquet:"name=v,type=LIST,valuetype=BYTE_ARRAY"`
		})},
		{"map", new(struct {
			V map[int32]string `parquet:"name=v,type=MAP,keytype=INT32,valuetype=BYTE_ARRAY"`
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parquet.NewWriter[any](ctx, new(bytes.Buffer), parquet.WithSchema(tc.obj))
			require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
			require.ErrorContains(t, err, "use []byte")
			_, err = parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithSchema(tc.obj))
			require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
			require.ErrorContains(t, err, "use []byte")
		})
	}
	t.Run("schema override", func(t *testing.T) {
		override := parquet.WithSchema(new(binaryRow))
		bad, err := parquet.NewWriter[stringRow](ctx, new(bytes.Buffer), override)
		require.NoError(t, err)
		require.ErrorContains(t, bad.Write(ctx, stringRow{"abc"}), "use []byte")
		r, err := parquet.NewReader[stringRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), override)
		require.NoError(t, err)
		defer func() { require.NoError(t, r.Close()) }()
		_, err = r.Read(ctx, make([]stringRow, 1))
		require.ErrorContains(t, err, "use []byte")
	})
	t.Run("file annotation", func(t *testing.T) {
		r, err := parquet.NewReader[textRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		if err == nil {
			defer func() { require.NoError(t, r.Close()) }()
			_, err = r.Read(ctx, make([]textRow, 1))
		}
		require.ErrorIs(t, err, parquet.ErrSchemaMismatch)
	})
}

func TestTextAnnotations(t *testing.T) {
	type status string
	type row struct {
		Document string `parquet:"name=document,type=BYTE_ARRAY,logicaltype=JSON,encoding=RLE_DICTIONARY"`
		State    status `parquet:"name=state,type=BYTE_ARRAY,convertedtype=ENUM,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	want := row{`{ "n": 1.00 }`, "READY"}
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, want))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size)
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, want, got[0])
	require.NoError(t, r.Close())
	for _, tc := range []struct {
		name   string
		opts   []parquet.ReaderOption
		values []any
	}{
		{"default", nil, []any{want.Document, string(want.State)}},
		{"byte slices", []parquet.ReaderOption{parquet.WithByteSlices(true)}, []any{[]byte(want.Document), []byte(want.State)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), size, tc.opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			data := make([]any, 1)
			_, err = rows.Read(ctx, data)
			require.NoError(t, err)
			columns, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), size, tc.opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, columns.Close()) }()
			for i, value := range tc.values {
				require.Equal(t, value, reflect.ValueOf(data[0]).Field(i).Interface())
				values, _, _, err := columns.ReadColumn(ctx, leafAt(columns.Schema(), int64(i)), 1)
				require.NoError(t, err)
				require.Equal(t, []any{value}, values)
				dict, err := columns.ReadDictionaryPageValues(ctx, 0, int32(i))
				require.NoError(t, err)
				require.Equal(t, []any{value}, dict)
				footer := columns.Footer()
				lo, hi, err := columns.DecodeStatisticsMinMax(footer.Schema[i+1], footer.RowGroups[0].Columns[i].MetaData.Statistics)
				require.NoError(t, err)
				require.Equal(t, value, lo)
				require.Equal(t, value, hi)
			}
		})
	}
}

func TestCompositeBinaryMapKey(t *testing.T) {
	type nested struct {
		Code string `parquet:"name=code,type=FIXED_LEN_BYTE_ARRAY,length=2"`
	}
	type key struct {
		ID     string `parquet:"name=id,type=BYTE_ARRAY"`
		Nested nested `parquet:"name=nested"`
	}
	type row struct {
		Entries map[key][]byte `parquet:"name=entries,type=MAP,keytype=STRUCT,valuetype=BYTE_ARRAY"`
	}
	type invalidRow struct {
		Entries map[key]nested `parquet:"name=entries,type=MAP,keytype=STRUCT,valuetype=STRUCT"`
	}
	_, err := parquet.NewWriter[invalidRow](t.Context(), &bytes.Buffer{})
	require.ErrorContains(t, err, "field [Code]: FIXED_LEN_BYTE_ARRAY does not accept string")

	want := row{Entries: map[key][]byte{
		{"\x00\xff", nested{"ab"}}:       {1, 2},
		{"\x00\xff", nested{"\xff\x00"}}: {3, 4},
	}}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, want))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size)
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, want, got[0])
	require.NoError(t, r.Close())
	for _, byteSlices := range []bool{false, true} {
		rows, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), size, parquet.WithByteSlices(byteSlices))
		require.NoError(t, err)
		data := make([]any, 1)
		_, err = rows.Read(ctx, data)
		require.NoError(t, err)
		entries := reflect.ValueOf(data[0]).Field(0)
		require.Equal(t, len(want.Entries), entries.Len())
		iter := entries.MapRange()
		for iter.Next() {
			k := iter.Key()
			id := k.Field(0).Interface().(string)
			code := k.Field(1).Field(0).Interface().(string)
			require.Equal(t, want.Entries[key{id, nested{code}}], iter.Value().Interface())
		}
		require.NoError(t, rows.Close())
	}
}

func TestKeyRetrieverDeadline(t *testing.T) {
	key := []byte("0123456789abcdef")
	md := []byte("kms")
	var buf bytes.Buffer
	w, err := parquet.NewWriter[testRow](t.Context(), &buf, parquet.WithFooterKey(key), parquet.WithFooterKeyMetadata(md))
	require.NoError(t, err)
	require.NoError(t, w.Close())

	for _, tc := range []struct {
		name string
		open func(context.Context, parquet.KeyRetriever) error
	}{
		{"reader footer", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewReader[testRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithKeyRetriever(get))
			return err
		}},
		{"writer footer", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{}, parquet.WithFooterKeyMetadata(md), parquet.WithKeyRetriever(get))
			return err
		}},
		{"writer column", func(ctx context.Context, get parquet.KeyRetriever) error {
			_, err := parquet.NewWriter[testRow](ctx, &bytes.Buffer{}, parquet.WithFooterKey(key),
				parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKeyByMetadata(md)), parquet.WithKeyRetriever(get))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err := tc.open(ctx, func(lookup context.Context, metadata []byte) ([]byte, error) {
					require.Equal(t, md, metadata)
					require.Same(t, ctx, lookup)
					<-lookup.Done()
					return nil, lookup.Err()
				})
				require.ErrorIs(t, err, context.DeadlineExceeded)
			})
		})
	}
}

func TestEncryptionOptionsCopyAtCall(t *testing.T) {
	footerKey, footerID := []byte("0123456789abcdef"), []byte("footer-id")
	retriever := func(_ context.Context, metadata []byte) ([]byte, error) {
		if !bytes.Equal(metadata, footerID) {
			return nil, errors.New("unknown footer key metadata")
		}
		return bytes.Clone(footerKey), nil
	}
	// keys holds one side's copy of every byte argument.
	type keys struct{ footer, footerID, column, prefix, fileUnique []byte }
	fresh := func() keys {
		return keys{bytes.Clone(footerKey), bytes.Clone(footerID), []byte("fedcba9876543210"), []byte("prefix"), []byte("file-unique1")}
	}
	scribble := func(k keys, c byte) {
		for _, b := range [][]byte{k.footer, k.footerID, k.column, k.prefix, k.fileUnique} {
			b[0] = c
		}
	}
	tests := []struct {
		name   string
		writer func(keys) []parquet.WriterOption
		reader func(keys) []parquet.ReaderOption
	}{
		{
			"footer key",
			func(k keys) []parquet.WriterOption { return []parquet.WriterOption{parquet.WithFooterKey(k.footer)} },
			func(k keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithFooterKey(k.footer)} },
		},
		{
			"encryption config",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithEncryption(parquet.EncryptionConfig{FooterKey: k.footer})}
			},
			func(k keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithFooterKey(k.footer)} },
		},
		{
			"footer key metadata",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKeyMetadata(k.footerID), parquet.WithKeyRetriever(retriever)}
			},
			func(keys) []parquet.ReaderOption { return []parquet.ReaderOption{parquet.WithKeyRetriever(retriever)} },
		},
		{
			"supplied AAD prefix",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKey(k.footer), parquet.WithAADPrefix(k.prefix), parquet.WithSupplyAADPrefix(true)}
			},
			func(k keys) []parquet.ReaderOption {
				return []parquet.ReaderOption{parquet.WithFooterKey(k.footer), parquet.WithAADPrefix(k.prefix)}
			},
		},
		{
			"column key",
			func(k keys) []parquet.WriterOption {
				return []parquet.WriterOption{parquet.WithFooterKey(k.footer), parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnKey(k.column))}
			},
			func(k keys) []parquet.ReaderOption {
				return []parquet.ReaderOption{parquet.WithFooterKey(k.footer), parquet.WithColumnKey(parquet.ColumnPath{"name"}, k.column)}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Each side changes its bytes differently once its options exist, so a late copy fails the round trip.
			w := fresh()
			writerOpts := append(tc.writer(w), parquet.WithAADFileUnique(w.fileUnique))
			scribble(w, 'X')
			var buf bytes.Buffer
			pw, err := parquet.NewWriter[testRow](t.Context(), &buf, writerOpts...)
			require.NoError(t, err)
			require.NoError(t, pw.Write(t.Context(), testRow{ID: 1, Name: "a"}))
			require.NoError(t, pw.Close())

			r := fresh()
			readerOpts := tc.reader(r)
			scribble(r, 'Y')
			pr, err := parquet.NewReader[testRow](t.Context(), bytes.NewReader(buf.Bytes()), int64(buf.Len()), readerOpts...)
			require.NoError(t, err)
			rows := make([]testRow, 2)
			n, err := pr.Read(t.Context(), rows)
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, []testRow{{ID: 1, Name: "a"}}, rows[:n])
			require.Equal(t, []byte("file-unique1"), pr.FileCryptoMetaData().GetEncryptionAlgorithm().GetAES_GCM_V1().GetAadFileUnique())
			require.NoError(t, pr.Close())
		})
	}
}

func TestEnforceUTF8Rows(t *testing.T) {
	type row struct {
		Raw  []byte `parquet:"name=raw,type=BYTE_ARRAY,encoding=RLE_DICTIONARY"`
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	bad := row{[]byte{0xff}, "\xff"}
	good := row{[]byte{0xfe, 0}, "世界"}
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf, parquet.WithEnforceUTF8(true))
	require.NoError(t, err)
	require.ErrorIs(t, w.Write(ctx, bad), parquet.ErrUnrenderable)
	require.NoError(t, w.Write(ctx, good))
	require.NoError(t, w.Close())
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()), parquet.WithEnforceUTF8(true))
	require.NoError(t, err)
	got := make([]row, 1)
	_, err = r.Read(ctx, got)
	require.NoError(t, err)
	require.Equal(t, good, got[0])
	require.Equal(t, int64(1), r.Footer().NumRows)
	require.NoError(t, r.Close())
}

func TestEnforceUTF8Read(t *testing.T) {
	type row struct {
		Text string `parquet:"name=text,type=BYTE_ARRAY,convertedtype=UTF8,encoding=RLE_DICTIONARY"`
	}
	ctx := t.Context()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[row](ctx, &buf)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, row{"\xff"}))
	require.NoError(t, w.Close())
	size := int64(buf.Len())
	opts := []parquet.ReaderOption{parquet.WithEnforceUTF8(true), parquet.WithByteSlices(true)}
	r, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), size, opts...)
	require.NoError(t, err)
	_, err = r.Read(ctx, make([]row, 1))
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.NoError(t, r.Close())
	c, err := parquet.NewColumnReader(ctx, bytes.NewReader(buf.Bytes()), size, opts...)
	require.NoError(t, err)
	text := []error{&parquet.TextError{Column: parquet.ColumnPath{"text"}}}
	_, _, _, err = c.ReadColumn(ctx, leafAt(c.Schema(), 0), 1)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.Equal(t, text, formatErrorParts(err))
	_, err = c.ReadDictionaryPageValues(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.Equal(t, text, formatErrorParts(err))
	_, _, err = c.DecodeStatisticsMinMax(c.Footer().Schema[1], c.Footer().RowGroups[0].Columns[0].MetaData.Statistics)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.Equal(t, text, formatErrorParts(err))
	_, err = c.ReadColumnIndex(ctx, 0, 0)
	require.ErrorIs(t, err, parquet.ErrUnrenderable)
	require.Equal(t, []error{&parquet.IndexError{Column: parquet.ColumnPath{"text"}}}, formatErrorParts(err))
	require.NoError(t, c.Close())
}

func TestTypeMappingRoundTrip(t *testing.T) {
	ctx := t.Context()
	i32 := func(v int32) *int32 { return &v }

	t.Run("nullability_and_repetition", func(t *testing.T) {
		type inner struct {
			A *int32 `parquet:"name=a, type=INT32"`
		}
		type row struct {
			Req      int32              `parquet:"name=req, type=INT32"`
			Opt      *int32             `parquet:"name=opt, type=INT32"`
			OptGroup *inner             `parquet:"name=opt_group"`
			OptList  *[]*int32          `parquet:"name=opt_list, type=LIST, valuetype=INT32"`
			OptMap   *map[string]*int32 `parquet:"name=opt_map, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
			Rep      []int32            `parquet:"name=rep, type=INT32, repetitiontype=REPEATED"`
			Unk      *int32             `parquet:"name=unk, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL"`
		}
		emptyList := []*int32{}
		listWithNull := []*int32{nil, i32(42)}
		emptyMap := map[string]*int32{}
		mapWithNull := map[string]*int32{"a": nil, "b": i32(7)}
		in := []row{
			{Req: 1, Opt: nil, OptGroup: nil, OptList: nil, OptMap: nil, Rep: nil, Unk: nil},
			{Req: 2, Opt: i32(0), OptGroup: &inner{A: nil}, OptList: &emptyList, OptMap: &emptyMap, Rep: []int32{}, Unk: nil},
			{Req: 3, Opt: i32(99), OptGroup: &inner{A: i32(5)}, OptList: &listWithNull, OptMap: &mapWithNull, Rep: []int32{10, 20}, Unk: nil},
		}
		var buf bytes.Buffer
		pw, err := parquet.NewWriter[row](ctx, &buf)
		require.NoError(t, err)
		for _, r := range in {
			require.NoError(t, pw.Write(ctx, r))
		}
		require.NoError(t, pw.Close())

		pr, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.Close()) }()
		got := make([]row, len(in))
		n, err := pr.Read(ctx, got)
		require.NoError(t, err)
		require.Equal(t, int64(len(in)), n)

		// Three-state preservation for optional scalar, struct, LIST, and MAP.
		require.Nil(t, got[0].Opt)
		require.Nil(t, got[0].OptGroup)
		require.Nil(t, got[0].OptList)
		require.Nil(t, got[0].OptMap)
		require.Equal(t, i32(0), got[1].Opt)
		require.NotNil(t, got[1].OptGroup)
		require.Nil(t, got[1].OptGroup.A)
		require.NotNil(t, got[1].OptList)
		require.Empty(t, *got[1].OptList)
		require.NotNil(t, got[1].OptMap)
		require.Empty(t, *got[1].OptMap)
		require.Equal(t, in[2], got[2])
		// REPEATED collapses empty []int32{} and nil to nil slice on read.
		require.Nil(t, got[0].Rep)
		require.Nil(t, got[1].Rep)

		// Reading OPTIONAL scalar into a non-pointer field collapses nil to zero.
		type flatOpt struct {
			Opt int32 `parquet:"name=opt, type=INT32, repetitiontype=OPTIONAL"`
		}
		prFlat, err := parquet.NewReader[flatOpt](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, prFlat.Close()) }()
		flat := make([]flatOpt, 3)
		_, err = prFlat.Read(ctx, flat)
		require.NoError(t, err)
		require.Equal(t, []flatOpt{{0}, {0}, {99}}, flat)
	})

	t.Run("nested_list_and_map_via_json_schema", func(t *testing.T) {
		const schemaJSON = `{
			"Tag": "name=parquet_go_root",
			"Fields": [
				{"Tag": "name=list2d, inname=List2D, type=LIST", "Fields": [
					{"Tag": "name=element, type=LIST", "Fields": [
						{"Tag": "name=element, type=INT32, repetitiontype=OPTIONAL"}
					]}
				]},
				{"Tag": "name=list_of_map, inname=ListOfMap, type=LIST", "Fields": [
					{"Tag": "name=element, type=MAP", "Fields": [
						{"Tag": "name=key, type=BYTE_ARRAY, logicaltype=STRING"},
						{"Tag": "name=value, type=INT32, repetitiontype=OPTIONAL"}
					]}
				]},
				{"Tag": "name=map_of_list, inname=MapOfList, type=MAP", "Fields": [
					{"Tag": "name=key, type=BYTE_ARRAY, logicaltype=STRING"},
					{"Tag": "name=value, type=LIST", "Fields": [
						{"Tag": "name=element, type=INT32, repetitiontype=OPTIONAL"}
					]}
				]},
				{"Tag": "name=map_of_map, inname=MapOfMap, type=MAP", "Fields": [
					{"Tag": "name=key, type=BYTE_ARRAY, logicaltype=STRING"},
					{"Tag": "name=value, type=MAP", "Fields": [
						{"Tag": "name=key, type=BYTE_ARRAY, logicaltype=STRING"},
						{"Tag": "name=value, type=INT32, repetitiontype=OPTIONAL"}
					]}
				]}
			]
		}`
		type row struct {
			List2D    [][]*int32
			ListOfMap []map[string]*int32
			MapOfList map[string][]*int32
			MapOfMap  map[string]map[string]*int32
		}
		in := row{
			List2D:    [][]*int32{{i32(1), nil}, {}},
			ListOfMap: []map[string]*int32{{"k": i32(1), "n": nil}, {}},
			MapOfList: map[string][]*int32{"nums": {i32(10), nil}, "empty": {}},
			MapOfMap:  map[string]map[string]*int32{"outer": {"inner": i32(3)}},
		}
		var buf bytes.Buffer
		pw, err := parquet.NewWriter[row](ctx, &buf, parquet.WithSchema(schemaJSON))
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, in))
		require.NoError(t, pw.Close())

		pr, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, pr.Close()) }()
		rows := make([]any, 1)
		_, err = pr.Read(ctx, rows)
		require.NoError(t, err)
		jf, err := parquet.ConvertToJSONFriendly(rows[0], pr.Schema())
		require.NoError(t, err)
		gotJSON, err := json.Marshal(jf)
		require.NoError(t, err)
		require.JSONEq(t, `{"list2d":[[1,null],[]],"list_of_map":[{"k":1,"n":null},{}],"map_of_list":{"empty":[],"nums":[10,null]},"map_of_map":{"outer":{"inner":3}}}`, string(gotJSON))
	})

	t.Run("decimals_timestamps_unsigned_binary", func(t *testing.T) {
		type row struct {
			Dec32   int32  `parquet:"name=dec32, type=INT32, logicaltype=DECIMAL, logicaltype.precision=9, logicaltype.scale=2"`
			Dec64   int64  `parquet:"name=dec64, type=INT64, logicaltype=DECIMAL, logicaltype.precision=18, logicaltype.scale=4"`
			DecFLBA []byte `parquet:"name=dec_flba, type=FIXED_LEN_BYTE_ARRAY, length=16, logicaltype=DECIMAL, logicaltype.precision=38, logicaltype.scale=6"`
			DecBA   []byte `parquet:"name=dec_ba, type=BYTE_ARRAY, logicaltype=DECIMAL, logicaltype.precision=20, logicaltype.scale=3"`
			DateOOR int32  `parquet:"name=date_oor, type=INT32, logicaltype=DATE"`
			TsUTC   int64  `parquet:"name=ts_utc, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=true, logicaltype.unit=MILLIS"`
			TsLoc   int64  `parquet:"name=ts_loc, type=INT64, logicaltype=TIMESTAMP, logicaltype.isadjustedtoutc=false, logicaltype.unit=MILLIS"`
			U32     uint32 `parquet:"name=u32, type=INT32, logicaltype=INTEGER, logicaltype.bitwidth=32, logicaltype.issigned=false"`
			U64     uint64 `parquet:"name=u64, type=INT64, logicaltype=INTEGER, logicaltype.bitwidth=64, logicaltype.issigned=false"`
			RawBin  []byte `parquet:"name=raw_bin, type=BYTE_ARRAY"`
			Text    string `parquet:"name=text, type=BYTE_ARRAY, logicaltype=STRING"`
		}
		flba := make([]byte, 16)
		binary.BigEndian.PutUint64(flba[8:], 1234567890123456)
		in := row{
			Dec32:   -999999999,
			Dec64:   123456789012345678,
			DecFLBA: flba,
			DecBA:   []byte{0xfb, 0x2e}, // -1234 => -1.234
			DateOOR: 2932897,            // year 10000 => renders as numeric day count
			TsUTC:   1704067200123,
			TsLoc:   1704067200123,
			U32:     math.MaxUint32,
			U64:     math.MaxUint64,
			RawBin:  []byte{0xff, 0xfe, 0x00},
			Text:    "hello",
		}
		var buf bytes.Buffer
		pw, err := parquet.NewWriter[row](ctx, &buf)
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, in))
		require.NoError(t, pw.Close())

		// Typed read preserves exact unsigned values and raw fields.
		prTyped, err := parquet.NewReader[row](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, prTyped.Close()) }()
		gotTyped := make([]row, 1)
		_, err = prTyped.Read(ctx, gotTyped)
		require.NoError(t, err)
		require.Equal(t, in, gotTyped[0])

		// Inferred Reader[any] returns signed physical bits (-1 for MaxUint32/MaxUint64),
		// while ConvertToJSONFriendly renders unsigned numbers, exact decimals, and out-of-range DATE day count.
		prAny, err := parquet.NewReader[any](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, prAny.Close()) }()
		rows := make([]any, 1)
		_, err = prAny.Read(ctx, rows)
		require.NoError(t, err)
		rv := reflect.ValueOf(rows[0])
		require.Equal(t, int32(-1), rv.FieldByName("U32").Interface())
		require.Equal(t, int64(-1), rv.FieldByName("U64").Interface())

		jf, err := parquet.ConvertToJSONFriendly(rows[0], prAny.Schema())
		require.NoError(t, err)
		gotJSON, err := json.Marshal(jf)
		require.NoError(t, err)
		// Decode with UseNumber so high-precision decimals and MaxUint64 are checked exactly, not as float64.
		dec := json.NewDecoder(bytes.NewReader(gotJSON))
		dec.UseNumber()
		var gotMap map[string]any
		require.NoError(t, dec.Decode(&gotMap))
		require.Equal(t, map[string]any{
			"date_oor": json.Number("2932897"),
			"dec32":    json.Number("-9999999.99"),
			"dec64":    json.Number("12345678901234.5678"),
			"dec_ba":   json.Number("-1.234"),
			"dec_flba": json.Number("1234567890.123456"),
			"raw_bin":  "//4A",
			"text":     "hello",
			"ts_loc":   "2024-01-01T00:00:00.123",
			"ts_utc":   "2024-01-01T00:00:00.123Z",
			"u32":      json.Number("4294967295"),
			"u64":      json.Number("18446744073709551615"),
		}, gotMap)
	})

	t.Run("variant_null_states_and_value_preservation", func(t *testing.T) {
		type writeRow struct {
			Opt *parquet.Variant `parquet:"name=opt, type=VARIANT"`
		}
		vNull, err := parquet.AnyToVariant(nil)
		require.NoError(t, err)
		vObj, err := parquet.AnyToVariant(map[string]any{"k": int64(1)})
		require.NoError(t, err)
		var buf bytes.Buffer
		pw, err := parquet.NewWriter[writeRow](ctx, &buf)
		require.NoError(t, err)
		require.NoError(t, pw.Write(ctx, writeRow{Opt: nil}))    // absent
		require.NoError(t, pw.Write(ctx, writeRow{Opt: &vNull})) // present VARIANT null (0x00)
		require.NoError(t, pw.Write(ctx, writeRow{Opt: &vObj}))  // object value
		require.NoError(t, pw.Close())

		// Pointer *parquet.Variant preserves absent vs present encoded null.
		prPtr, err := parquet.NewReader[writeRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, prPtr.Close()) }()
		gotPtr := make([]writeRow, 3)
		_, err = prPtr.Read(ctx, gotPtr)
		require.NoError(t, err)
		require.Nil(t, gotPtr[0].Opt)
		require.NotNil(t, gotPtr[1].Opt)
		require.Equal(t, []byte{0x00}, gotPtr[1].Opt.Value)
		require.Equal(t, vObj, *gotPtr[2].Opt)

		// Non-pointer parquet.Variant reads absent as zero Variant{} and present null as encoded 0x00.
		type valRow struct {
			Opt parquet.Variant `parquet:"name=opt, type=VARIANT, repetitiontype=OPTIONAL"`
		}
		prVal, err := parquet.NewReader[valRow](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		require.NoError(t, err)
		defer func() { require.NoError(t, prVal.Close()) }()
		gotVal := make([]valRow, 3)
		_, err = prVal.Read(ctx, gotVal)
		require.NoError(t, err)
		require.Equal(t, parquet.Variant{}, gotVal[0].Opt)
		require.Equal(t, []byte{0x00}, gotVal[1].Opt.Value)
		require.Equal(t, vObj, gotVal[2].Opt)
	})
}

func Example() {
	type Student struct {
		Name string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
		Age  int32  `parquet:"name=age, type=INT32"`
	}

	ctx := context.Background()
	var buf bytes.Buffer
	w, err := parquet.NewWriter[Student](ctx, &buf)
	if err != nil {
		panic(err)
	}
	for _, s := range []Student{{Name: "Alice", Age: 20}, {Name: "Bob", Age: 22}} {
		if err := w.Write(ctx, s); err != nil {
			panic(err)
		}
	}
	if err := w.CloseContext(ctx); err != nil {
		panic(err)
	}

	r, err := parquet.NewReader[Student](ctx, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		panic(err)
	}
	defer func() { _ = r.CloseContext(ctx) }()

	for row, err := range r.Rows(ctx) {
		if err != nil {
			panic(err)
		}
		fmt.Printf("%s: %d\n", row.Name, row.Age)
	}
	// Output:
	// Alice: 20
	// Bob: 22
}
