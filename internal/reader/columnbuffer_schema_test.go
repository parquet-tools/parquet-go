package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/writer"
)

func TestReaderColumnSchemaMismatch(t *testing.T) {
	type group struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type row struct {
		Items []group `parquet:"name=items, repetitiontype=REPEATED"`
		Group *group  `parquet:"name=group"`
		Code  []byte  `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
	}
	ctx := context.Background()
	for _, count := range []int{0, 1} {
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriter(ctx, &buf, new(row))
		require.NoError(t, err)
		if count > 0 {
			require.NoError(t, pw.Write(ctx, row{Items: []group{{Value: 1}, {Value: 2}}, Group: &group{Value: 1 << 33}, Code: []byte("abcd")}))
		}
		require.NoError(t, pw.WriteStop(ctx))
		t.Run(fmt.Sprintf("%d-rows/compatible-projection", count), func(t *testing.T) {
			type projected struct {
				Renamed []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
			}
			f := bytes.NewReader(buf.Bytes())
			pr, err := NewParquetReader(ctx, f, f.Size(), new(projected))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pr.ReadStop(ctx)) })
			require.NoError(t, pr.Reset(ctx))
			rows := make([]projected, count)
			require.NoError(t, pr.Read(ctx, &rows))
			if count > 0 {
				require.Equal(t, []byte("abcd"), rows[0].Renamed)
			}
		})
		for _, tc := range []struct {
			name             string
			obj              any
			column, mismatch string
		}{
			{"type", new(struct {
				Code int32 `parquet:"name=code, type=INT32"`
			}), "code", "physical type"},
			{"missing", new(struct {
				Missing string `parquet:"name=missing, type=BYTE_ARRAY, convertedtype=UTF8"`
			}), "missing", "column not found"},
			{"moved repeated", `{"Tag":"name=root","Fields":[{"Tag":"name=items","Fields":[{"Tag":"name=value, type=INT64, repetitiontype=REPEATED"}]}]}`, "items.value", "REQUIRED in reader schema, REPEATED in file"},
			{"moved optional", `{"Tag":"name=root","Fields":[{"Tag":"name=group","Fields":[{"Tag":"name=value, type=INT64, repetitiontype=OPTIONAL"}]}]}`, "group.value", "OPTIONAL"},
			{"width", `{"Tag":"name=root","Fields":[{"Tag":"name=code, type=FIXED_LEN_BYTE_ARRAY, length=8"}]}`, "code", "length"},
			{"definition", new(struct {
				Group group `parquet:"name=group"`
			}), "value", "REQUIRED in reader schema, OPTIONAL in file"},
			{"repetition", `{"Tag":"name=root","Fields":[{"Tag":"name=group, repetitiontype=REPEATED","Fields":[{"Tag":"name=value, type=INT64"}]}]}`, "value", "REPEATED in reader schema, OPTIONAL in file"},
		} {
			t.Run(fmt.Sprintf("%d-rows/%s", count, tc.name), func(t *testing.T) {
				f := bytes.NewReader(buf.Bytes())
				var sh *schema.SchemaHandler
				var err error
				if js, ok := tc.obj.(string); ok {
					sh, err = schema.NewSchemaHandlerFromJSON(js)
				} else {
					sh, err = schema.NewSchemaHandlerFromStruct(tc.obj)
				}
				require.NoError(t, err)
				pr, err := NewParquetReader(ctx, f, f.Size(), tc.obj)
				if count == 0 {
					// A file without row groups has no data to misread, so it opens and reads no rows, as in v3.13.2.
					require.NoError(t, err)
					rows, err := pr.ReadByNumber(ctx, 1)
					require.NoError(t, err)
					require.Empty(t, rows)
					require.NoError(t, pr.ReadStop(ctx))
					_, err = NewColumnBuffer(f, f.Size(), pr.Footer, sh, sh.Columns()[0], nil)
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, tc.column)
				require.ErrorContains(t, err, tc.mismatch)
				require.Nil(t, pr.SchemaHandler)
				_, err = NewColumnBuffer(f, f.Size(), pr.Footer, sh, sh.Columns()[0], nil)
				require.ErrorContains(t, err, tc.column)
				require.ErrorContains(t, err, tc.mismatch)
			})
		}
	}
}

func TestColumnSchemaMissingPaths(t *testing.T) {
	type requested struct {
		Value int64 `parquet:"name=value, type=INT64"`
	}
	type stored struct {
		Other int64 `parquet:"name=other, type=INT64"`
	}
	file, err := schema.NewSchemaHandlerFromStruct(new(stored))
	require.NoError(t, err)
	dest, err := schema.NewSchemaHandlerFromStruct(new(requested))
	require.NoError(t, err)
	var mapping columnSchemaMapping
	fileSchema := func() *schema.SchemaHandler { return file }
	require.EqualError(t, mapping.validate(dest, fileSchema, schema.Leaves(dest)[0], false), "column not found in file schema: value")
}

func TestColumnSchemaMappingConcurrentLookups(t *testing.T) {
	file := footerSchemaHandler(t, writeStoredPathRows(t))
	requested, err := schema.NewSchemaHandlerFromStruct(new(storedPathRow))
	require.NoError(t, err)
	// A column reader builds no buffers at open, so concurrent bloom filter lookups may each start the match.
	var mapping columnSchemaMapping
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			require.Equal(t, 1, mapping.leafOrdinal(requested, func() *schema.SchemaHandler { return file }, schema.Leaves(requested)[1], false))
		})
	}
	wg.Wait()
}

func TestStandaloneColumnListAliases(t *testing.T) {
	data := writeListWrapperParquet(t, []listWrapperRecord{{V: []int32{1}, N: []listWrapperItem{{X: []int32{2}}}}}, renameListWrappers)
	f := bytes.NewReader(data)
	pr, err := NewParquetColumnReader(context.Background(), f, f.Size())
	require.NoError(t, err)
	requested, err := schema.NewSchemaHandlerFromStruct(new(listWrapperRecord))
	require.NoError(t, err)
	for _, path := range requested.Columns() {
		_, err := NewColumnBuffer(f, f.Size(), pr.Footer, requested, path, nil)
		require.NoError(t, err)
	}
}

func TestStandaloneColumnOfProjectedReader(t *testing.T) {
	type stored struct {
		Code  []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=4"`
		Label string `parquet:"name=label, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type projected struct {
		Label string `parquet:"name=label, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	for _, rows := range []int{0, 1} {
		t.Run(fmt.Sprintf("%d-rows", rows), func(t *testing.T) {
			ctx := context.Background()
			var data bytes.Buffer
			w, err := writer.NewParquetWriter(ctx, &data, new(stored))
			require.NoError(t, err)
			if rows > 0 {
				require.NoError(t, w.Write(ctx, stored{Code: []byte("abcd"), Label: "x"}))
			}
			require.NoError(t, w.WriteStop(ctx))
			f := bytes.NewReader(data.Bytes())
			pr, err := NewParquetReader(ctx, f, f.Size(), new(projected))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pr.ReadStop(ctx)) })
			cb, err := NewColumnBuffer(pr.r, pr.fileSize, pr.Footer, pr.SchemaHandler, pr.SchemaHandler.Columns()[0], nil)
			require.NoError(t, err)
			table, count, err := cb.ReadRows(1)
			require.NoError(t, err)
			require.EqualValues(t, rows, count)
			if rows == 0 {
				return
			}
			require.Equal(t, []any{"x"}, table.Values)

			// A schema whose only leaf is the second chunk's must still fail on that chunk's type.
			type wrong struct {
				Label []byte `parquet:"name=label, type=FIXED_LEN_BYTE_ARRAY, length=4"`
			}
			sh, err := schema.NewSchemaHandlerFromStruct(new(wrong))
			require.NoError(t, err)
			_, err = NewColumnBuffer(f, f.Size(), pr.Footer, sh, sh.Columns()[0], nil)
			require.EqualError(t, err, "column label: physical type FIXED_LEN_BYTE_ARRAY in reader schema, BYTE_ARRAY in file")
		})
	}
}

func TestReaderMatchesFileColumns(t *testing.T) {
	ctx := context.Background()
	testCases := map[string]struct {
		file            []string
		obj             any
		caseInsensitive bool
		want            string
		errMsg          string
	}{
		"name-is-internal-name-of-another-field": {
			file: []string{"B", "C"},
			obj: new(struct {
				A int32 `parquet:"name=B, type=INT32" json:"B"`
				B int32 `parquet:"name=C, type=INT32" json:"C"`
			}),
			want: `[{"B":1,"C":2}]`,
		},
		"crossed-names": {
			file: []string{"B", "C"},
			obj: new(struct {
				B int32 `parquet:"name=C, type=INT32" json:"C"`
				C int32 `parquet:"name=B, type=INT32" json:"B"`
			}),
			want: `[{"B":1,"C":2}]`,
		},
		"explicit-name-with-only-go-name-in-file": {
			file: []string{"Value"},
			obj: new(struct {
				Value int32 `parquet:"name=amount, type=INT32"`
			}),
			errMsg: "column not found in file schema: amount",
		},
		"omitted-name": {
			file: []string{"Value"},
			obj: new(struct {
				Value int32 `parquet:"type=INT32"`
			}),
			want: `[{"Value":1}]`,
		},
		"legacy-empty-name-with-omitted-name": {
			file: []string{""},
			obj: new(struct {
				Value int32 `parquet:"type=INT32"`
			}),
			errMsg: "column not found in file schema: Value",
		},
		"legacy-empty-name-with-explicit-empty-name": {
			file: []string{""},
			obj: new(struct {
				Value int32 `parquet:"name=, type=INT32"`
			}),
			want: `[{"Value":1}]`,
		},
		"case-only-tag-difference": {
			file: []string{"Value"},
			obj: new(struct {
				Value int32 `parquet:"name=value, type=INT32"`
			}),
			errMsg: "column not found in file schema: value",
		},
		"case-only-tag-difference-insensitive": {
			file: []string{"Value"},
			obj: new(struct {
				Value int32 `parquet:"name=value, type=INT32"`
			}),
			caseInsensitive: true,
			want:            `[{"Value":1}]`,
		},
		"exact-before-case-folded": {
			file: []string{"foo", "FOO"},
			obj: new(struct {
				A int32 `parquet:"name=FOO, type=INT32" json:"FOO"`
			}),
			caseInsensitive: true,
			want:            `[{"FOO":2}]`,
		},
		"case-folded": {
			file: []string{"FOO"},
			obj: new(struct {
				A int32 `parquet:"name=foo, type=INT32" json:"foo"`
			}),
			caseInsensitive: true,
			want:            `[{"foo":1}]`,
		},
		"case-folded-onto-two-fields": {
			file: []string{"foo", "FoO"},
			obj: new(struct {
				A int32 `parquet:"name=foo, type=INT32"`
				B int32 `parquet:"name=FOO, type=INT32"`
			}),
			caseInsensitive: true,
			errMsg:          "column FOO matches several file columns: foo, FoO",
		},
		"two-columns-case-folded-onto-one-field": {
			file: []string{"foo", "FoO"},
			obj: new(struct {
				A int32 `parquet:"name=FOO, type=INT32"`
			}),
			caseInsensitive: true,
			errMsg:          "column FOO matches several file columns: foo, FoO",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			md := make([]string, len(tc.file))
			row := make([]any, len(tc.file))
			for i, column := range tc.file {
				md[i] = "name=" + column + ", type=INT32"
				row[i] = int32(i + 1)
			}
			var buf bytes.Buffer
			pw, err := writer.NewCSVWriter(ctx, md, &buf, writer.WithNP(1))
			require.NoError(t, err)
			require.NoError(t, pw.Write(ctx, row))
			require.NoError(t, pw.WriteStop(ctx))

			opts := []ReaderOption{WithNP(1), WithCaseInsensitive(tc.caseInsensitive)}
			// Map order must not decide the match.
			for range 20 {
				pr, err := NewParquetReader(ctx, bytes.NewReader(buf.Bytes()), int64(len(buf.Bytes())), tc.obj, opts...)
				if tc.errMsg != "" {
					require.EqualError(t, err, tc.errMsg)
					continue
				}
				require.NoError(t, err)
				rows, err := pr.ReadByNumber(ctx, 1)
				require.NoError(t, err)
				got, err := json.Marshal(rows)
				require.NoError(t, err)
				require.JSONEq(t, tc.want, string(got))
				require.NoError(t, pr.ReadStop(ctx))
			}
		})
	}
}

func TestReaderReportsTiedListAliases(t *testing.T) {
	type stored struct {
		Lower []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
		Upper []int32 `parquet:"name=Tags, type=LIST, valuetype=INT32"`
	}
	type projected struct {
		Tags []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
	}
	ctx := context.Background()
	data := rewriteFooter(t, writeFooterTestParquet(t, new(stored), stored{Lower: []int32{1}, Upper: []int32{2}}), renameListWrappers)

	pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(projected), WithNP(1))
	require.NoError(t, err)
	rows := make([]projected, 1)
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, []int32{1}, rows[0].Tags)
	require.NoError(t, pr.ReadStop(ctx))

	// Both columns reach the LIST only through other wrapper names, so no case-folded path names them.
	_, err = NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), new(projected), WithNP(1), WithCaseInsensitive(true))
	require.EqualError(t, err, "column tags.list.element matches several file columns: tags.bag.array_element, Tags.bag.array_element")
}

func TestStandaloneColumnMatchesFileNames(t *testing.T) {
	type row struct {
		A int32 `parquet:"name=x, type=INT32" json:"x"`
	}
	ctx := context.Background()
	var buf bytes.Buffer
	pw, err := writer.NewCSVWriter(ctx, []string{"name=A, type=INT32", "name=x, type=INT32"}, &buf, writer.WithNP(1))
	require.NoError(t, err)
	require.NoError(t, pw.Write(ctx, []any{int32(1), int32(2)}))
	require.NoError(t, pw.WriteStop(ctx))
	pf := bytes.NewReader(buf.Bytes())

	pr, err := NewParquetReader(ctx, pf, pf.Size(), new(row), WithNP(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
	rows := make([]row, 1)
	require.NoError(t, pr.Read(ctx, &rows))
	require.Equal(t, int32(2), rows[0].A)

	// A standalone buffer matches by file name too, never by the Go name A.
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	cb, err := NewColumnBuffer(pf, pf.Size(), pr.Footer, sh, sh.Columns()[0], nil)
	require.NoError(t, err)
	table, _, err := cb.ReadRows(1)
	require.NoError(t, err)
	require.Equal(t, []any{int32(2)}, table.Values)
}

func TestReaderMatchesFileLeavesOnly(t *testing.T) {
	type group struct {
		Child int32 `parquet:"name=Child, type=INT32" json:"Child"`
	}
	type stored struct {
		X int32 `parquet:"name=X, type=INT32"`
		G group `parquet:"name=x"`
	}
	// File column X names a group in each reader, which must not stop the scalar from reading it.
	testCases := map[string]struct {
		obj             any
		caseInsensitive bool
	}{
		"exact": {obj: new(struct {
			A int32 `parquet:"name=X, type=INT32" json:"X"`
			X group `parquet:"name=x" json:"G"`
		})},
		"case-folded": {obj: new(struct {
			A int32 `parquet:"name=x, type=INT32" json:"X"`
			G group `parquet:"name=X" json:"G"`
		}), caseInsensitive: true},
	}
	ctx := context.Background()
	data := writeFooterTestParquet(t, new(stored), stored{X: 1, G: group{Child: 2}})
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			pr, err := NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), tc.obj, WithNP(1), WithCaseInsensitive(tc.caseInsensitive))
			require.NoError(t, err)
			defer func() { require.NoError(t, pr.ReadStop(ctx)) }()
			rows, err := pr.ReadByNumber(ctx, 1)
			require.NoError(t, err)
			got, err := json.Marshal(rows)
			require.NoError(t, err)
			require.JSONEq(t, `[{"X":1,"G":{"Child":2}}]`, string(got))
		})
	}
}

func TestLocateChunk(t *testing.T) {
	t.Parallel()

	plain := &format.ColumnChunk{MetaData: &format.ColumnMetaData{PathInSchema: []string{"a"}}}
	columnKey := &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"b"}}}
	hidden := &format.ColumnChunk{CryptoMetadata: columnKey, EncryptedColumnMetadata: []byte{1}}
	unreadable := &format.ColumnChunk{CryptoMetadata: columnKey}
	bare := &format.ColumnChunk{}
	isB := func(path []string) bool { return len(path) == 1 && path[0] == "b" }
	twoLeaves := leafSchemaHandler(schema.Tag{}, schema.Tag{InName: "A", ExName: "a"}, schema.Tag{InName: "B", ExName: "b"})

	tests := []struct {
		name    string
		chunks  []*format.ColumnChunk
		file    *schema.SchemaHandler
		want    int
		wantErr string
	}{
		{"stored path of a hidden chunk", []*format.ColumnChunk{nil, plain, hidden}, nil, 2, ""},
		{"no stored path matches", []*format.ColumnChunk{plain, bare}, nil, -1, ""},
		{"hidden chunk by position", []*format.ColumnChunk{plain, hidden}, twoLeaves, 1, ""},
		{"chunk without metadata or column key", []*format.ColumnChunk{plain, bare}, twoLeaves, -1, "row group 0 column chunk 1 has no metadata"},
		{"column-key chunk without encrypted metadata", []*format.ColumnChunk{plain, unreadable}, twoLeaves, -1, "row group 0 column chunk 1 has no metadata"},
		{"no stored path for a column-key chunk without encrypted metadata", []*format.ColumnChunk{plain, unreadable}, nil, -1, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := locateChunk(tt.chunks, 0, tt.file, 1, isB)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestHiddenChunk(t *testing.T) {
	t.Parallel()

	columnKey := &format.ColumnCryptoMetaData{ENCRYPTION_WITH_COLUMN_KEY: &format.EncryptionWithColumnKey{PathInSchema: []string{"b"}}}
	footerKey := &format.ColumnCryptoMetaData{ENCRYPTION_WITH_FOOTER_KEY: format.NewEncryptionWithFooterKey()}
	tests := []struct {
		name  string
		chunk *format.ColumnChunk
		want  []string
	}{
		{"nil chunk", nil, nil},
		{"plaintext chunk", &format.ColumnChunk{MetaData: &format.ColumnMetaData{PathInSchema: []string{"a"}}}, nil},
		{"column key, metadata decrypted", &format.ColumnChunk{MetaData: &format.ColumnMetaData{}, CryptoMetadata: columnKey, EncryptedColumnMetadata: []byte{1}}, nil},
		{"column key, metadata still encrypted", &format.ColumnChunk{CryptoMetadata: columnKey, EncryptedColumnMetadata: []byte{1}}, []string{"b"}},
		{"column key, no metadata anywhere", &format.ColumnChunk{CryptoMetadata: columnKey}, nil},
		{"footer key, metadata still encrypted", &format.ColumnChunk{CryptoMetadata: footerKey, EncryptedColumnMetadata: []byte{1}}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, hiddenChunkPath(tt.chunk))
			require.Equal(t, tt.want != nil, hiddenChunk(tt.chunk))
		})
	}
}

// withFooter returns data, an unencrypted file, with its footer replaced by what change makes of it.
func withFooter(t *testing.T, data []byte, change func(*format.FileMetaData)) []byte {
	t.Helper()
	pr, err := NewParquetColumnReader(t.Context(), bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)
	defer func() { require.NoError(t, pr.ReadStop(t.Context())) }()
	footerSize, err := pr.GetFooterSize(t.Context())
	require.NoError(t, err)
	change(pr.Footer)
	footer := thrift.NewTMemoryBuffer()
	require.NoError(t, pr.Footer.Write(t.Context(), thrift.NewTCompactProtocolConf(footer, nil)))
	out := append(bytes.Clone(data[:len(data)-8-int(footerSize)]), footer.Bytes()...)
	out = binary.LittleEndian.AppendUint32(out, uint32(footer.Len()))
	return append(out, "PAR1"...)
}

func TestReaderInvalidFileLeaf(t *testing.T) {
	type row struct {
		Good int64  `parquet:"name=good, type=INT64"`
		I32  int32  `parquet:"name=i32, type=INT32"`
		Code []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=8"`
	}
	write := func(rows int) []byte {
		var buf bytes.Buffer
		pw, err := writer.NewParquetWriter(t.Context(), &buf, new(row))
		require.NoError(t, err)
		for range rows {
			require.NoError(t, pw.Write(t.Context(), row{Good: 7, I32: 2, Code: []byte("abcdefgh")}))
		}
		require.NoError(t, pw.WriteStop(t.Context()))
		return buf.Bytes()
	}
	const i32, code = 2, 3 // positions in the footer schema
	decimal := func(precision, scale int32) *format.LogicalType {
		return &format.LogicalType{DECIMAL: &format.DecimalType{Precision: precision, Scale: scale}}
	}

	for name, tc := range map[string]struct {
		element int
		change  func(*format.SchemaElement)
		wantErr string
		want    any // the physical value, when the column still reads
	}{
		"decimal":                     {element: i32, change: func(se *format.SchemaElement) { se.LogicalType = decimal(9, 2) }, want: int32(2)},
		"decimal without a precision": {element: i32, change: func(se *format.SchemaElement) { se.LogicalType = decimal(0, 5) }, wantErr: "invalid schema element: invalid DECIMAL precision 0 and scale 5"},
		"decimal precision too large": {element: i32, change: func(se *format.SchemaElement) { se.LogicalType = decimal(10, 2) }, wantErr: "DECIMAL precision 10 exceeds maximum 9 for INT32"},
		"legacy decimal without a precision": {element: i32, change: func(se *format.SchemaElement) {
			se.ConvertedType = common.ToPtr(format.ConvertedType_DECIMAL)
		}, wantErr: "invalid schema element: invalid DECIMAL precision 0 and scale 0"},
		"integer width": {element: i32, change: func(se *format.SchemaElement) {
			se.LogicalType = &format.LogicalType{INTEGER: &format.IntType{BitWidth: 24, IsSigned: true}}
		}, wantErr: "invalid INTEGER bit width 24, expected 8, 16, 32 or 64"},
		"fixed length missing": {element: code, change: func(se *format.SchemaElement) { se.TypeLength = nil }, wantErr: "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0"},
		"fixed length zero":    {element: code, change: func(se *format.SchemaElement) { se.TypeLength = common.ToPtr(int32(0)) }, wantErr: "FIXED_LEN_BYTE_ARRAY requires a positive length, got 0"},
		// The spec has readers ignore an annotation on a physical type it does not belong to.
		"uuid of 8 bytes": {element: code, change: func(se *format.SchemaElement) { se.LogicalType = &format.LogicalType{UUID: format.NewUUIDType()} }, want: []byte("abcdefgh")},
		"string on int32": {element: i32, change: func(se *format.SchemaElement) { se.LogicalType = &format.LogicalType{STRING: format.NewStringType()} }, want: int32(2)},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			change := func(footer *format.FileMetaData) { tc.change(footer.Schema[tc.element]) }
			data := withFooter(t, write(3), change)
			open := func(obj any) (*ParquetReader, error) {
				return NewParquetReader(ctx, bytes.NewReader(data), int64(len(data)), obj)
			}

			// Metadata and the other columns stay readable, so the file can be inspected.
			columns, err := NewParquetColumnReader(ctx, bytes.NewReader(data), int64(len(data)))
			require.NoError(t, err)
			defer func() { require.NoError(t, columns.ReadStop(ctx)) }()
			values, _, _, err := columns.ReadColumn(ctx, 1, 3)
			require.NoError(t, err)
			require.Equal(t, []any{int64(7), int64(7), int64(7)}, values)
			projection, err := open(new(struct {
				Good int64 `parquet:"name=good, type=INT64"`
			}))
			require.NoError(t, err)
			require.NoError(t, projection.ReadStop(ctx))

			// Every way to select the column gives the same answer.
			errs := map[string]error{}
			values, _, _, errs["column reader"] = columns.ReadColumn(ctx, int32(tc.element), 3)
			if tc.wantErr == "" {
				require.Equal(t, []any{tc.want, tc.want, tc.want}, values)
			}
			for name, obj := range map[string]any{
				"file schema": nil,
				"struct": map[int]any{
					i32: new(struct {
						I32 int32 `parquet:"name=i32, type=INT32"`
					}),
					code: new(struct {
						Code []byte `parquet:"name=code, type=FIXED_LEN_BYTE_ARRAY, length=8"`
					}),
				}[tc.element],
				"metadata schema": map[int]any{
					i32:  []string{"name=i32, type=INT32"},
					code: []string{"name=code, type=FIXED_LEN_BYTE_ARRAY, length=8"},
				}[tc.element],
			} {
				var pr *ParquetReader
				if pr, errs[name] = open(obj); errs[name] == nil {
					require.NoError(t, pr.ReadStop(ctx))
				}
			}
			for name, err := range errs {
				if tc.wantErr == "" {
					require.NoError(t, err, name)
					continue
				}
				require.ErrorIs(t, err, perr.ErrInvalidFile, name)
				require.NotErrorIs(t, err, perr.ErrSchemaMismatch, name)
				column := columnpath.Path{columns.Footer.Schema[tc.element].Name}
				var columnType *perr.ColumnTypeError
				require.ErrorAs(t, err, &columnType, name)
				require.Equal(t, column, columnType.Column, name)
				require.EqualError(t, columnType, "column "+column.String()+": "+tc.wantErr, name)
				require.ErrorContains(t, err, columnType.Error(), name)
			}
			if tc.wantErr == "" {
				return
			}

			// A file without row groups has no values to misread.
			data = withFooter(t, write(0), change)
			empty, err := open(nil)
			require.NoError(t, err)
			require.NoError(t, empty.ReadStop(ctx))
		})
	}
}
