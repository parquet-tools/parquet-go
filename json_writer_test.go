package parquet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go"
)

const testRowJSONSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`

func TestNewJSONWriter(t *testing.T) {
	testCases := map[string]struct {
		schema         string
		opts           []parquet.WriterOption
		nilWriter      bool
		typedNilWriter bool
		errMsg         string
	}{
		"valid":      {schema: testRowJSONSchema},
		"nil-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{nil}},
		"bad-schema": {schema: "bad", errMsg: "create schema from JSON"},
		"bad-option": {schema: testRowJSONSchema, opts: []parquet.WriterOption{parquet.WithNP(0)}, errMsg: "WithNP: value must be positive"},
		"nil-writer": {schema: testRowJSONSchema, nilWriter: true, errMsg: "writer is nil"},
		"typed-nil":  {schema: testRowJSONSchema, typedNilWriter: true, errMsg: "writer is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var out io.Writer = &bytes.Buffer{}
			if tc.nilWriter {
				out = nil
			}
			if tc.typedNilWriter {
				var buf *bytes.Buffer
				out = buf
			}
			w, err := parquet.NewJSONWriter(context.Background(), tc.schema, out, tc.opts...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, w.Schema())
		})
	}
}

func TestJSONWriterWrite(t *testing.T) {
	// Conversion failures are reported by Write.
	testCases := map[string]struct {
		rows   []any
		want   []testRow
		errMsg string
	}{
		"string-rows":    {rows: []any{`{"id":1,"name":"a"}`, `{"id":2,"name":"b"}`}, want: []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}},
		"byte-rows":      {rows: []any{[]byte(`{"id":1,"name":"a"}`)}, want: []testRow{{ID: 1, Name: "a"}}},
		"nil-row":        {rows: []any{nil}, errMsg: "cannot write nil row"},
		"malformed-json": {rows: []any{`{"id":`}, errMsg: "decode JSON row: unexpected EOF"},
		"wrong-type":     {rows: []any{`{"id":"one","name":"a"}`}, errMsg: `INT64 column takes a JSON number, got string "one"`},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out, parquet.WithNP(1))
			require.NoError(t, err)
			var errs []error
			for _, row := range tc.rows {
				errs = append(errs, w.Write(ctx, row))
			}
			errs = append(errs, w.Close())
			err = errors.Join(errs...)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, readTestRows(t, out.Bytes()))
		})
	}
}

func TestCreateJSONFile(t *testing.T) {
	var nilCtx context.Context
	testCases := map[string]struct {
		ctx    context.Context
		dir    string
		schema string
		errMsg string
	}{
		"valid":       {ctx: context.Background(), schema: testRowJSONSchema},
		"bad-schema":  {ctx: context.Background(), schema: "bad", errMsg: "create schema from JSON"},
		"missing-dir": {ctx: context.Background(), dir: filepath.Join(t.TempDir(), "missing"), schema: testRowJSONSchema, errMsg: "create file"},
		"nil-context": {ctx: nilCtx, schema: testRowJSONSchema, errMsg: "context is nil"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := tc.dir
			if dir == "" {
				dir = t.TempDir()
			}
			path := filepath.Join(dir, "rows.parquet")
			w, err := parquet.CreateJSONFile(tc.ctx, path, tc.schema)
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				require.Nil(t, w)
				return
			}
			require.NoError(t, err)
			require.NoError(t, w.Write(context.Background(), `{"id": 1, "name": "a"}`))
			require.NoError(t, w.Close())
			require.Equal(t, []testRow{{ID: 1, Name: "a"}}, readTestFile(t, path))
		})
	}
}

func TestJSONWriterRejectsRowAndContinues(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, `{"id":1,"name":"first"}`))
	var rejected *parquet.RowError
	require.ErrorAs(t, w.Write(ctx, `{"id":"invalid","name":"rejected"}`), &rejected)
	require.Equal(t, int64(1), rejected.Row)
	require.Same(t, rejected.Err, errors.Unwrap(rejected))
	require.NoError(t, w.Write(ctx, `{"id":2,"name":"last"}`))
	require.NoError(t, w.Close())
	require.Equal(t, []testRow{{ID: 1, Name: "first"}, {ID: 2, Name: "last"}}, readTestRows(t, out.Bytes()))
}

func TestJSONWriterRepeatedTakesOneArray(t *testing.T) {
	type row struct {
		ID int64   `parquet:"name=id, type=INT64"`
		R  []int64 `parquet:"name=r, type=INT64, repetitiontype=REPEATED"`
	}
	ctx := context.Background()
	var out bytes.Buffer
	w, err := parquet.NewJSONWriter(ctx, `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=r, type=INT64, repetitiontype=REPEATED"}]}`, &out)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, `{"id":1,"r":[1,2]}`))
	// A bare value used to be written as an empty field, and an array inside the array crashed Close.
	require.ErrorContains(t, w.Write(ctx, `{"id":2,"r":3}`), "column r is REPEATED and takes a JSON array of its elements")
	require.ErrorContains(t, w.Write(ctx, `{"id":3,"r":[[4]]}`), "not an array inside its array")
	require.NoError(t, w.Write(ctx, `{"id":4,"r":[]}`))
	require.NoError(t, w.Close())

	r, err := parquet.NewReader[row](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
	require.NoError(t, err)
	defer func() { require.NoError(t, r.Close()) }()
	got := make([]row, 3)
	n, err := r.Read(ctx, got)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, []row{{ID: 1, R: []int64{1, 2}}, {ID: 4}}, got[:n])
}

func TestJSONWriterListElementNames(t *testing.T) {
	// The footer takes the spec's names whatever the schema calls the element, and both a struct
	// and the JSON schema read it back.
	type listRow struct {
		Tags []int32 `parquet:"name=tags, type=LIST, valuetype=INT32"`
	}
	for _, element := range []string{"element", "item", "array_element"} {
		t.Run(element, func(t *testing.T) {
			ctx := context.Background()
			jsonSchema := `{"Tag":"name=root","Fields":[{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=` + element + `, type=INT32"}]}]}`
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, jsonSchema, &out)
			require.NoError(t, err)
			require.NoError(t, w.Write(ctx, `{"tags":[1,2]}`))
			require.NoError(t, w.Write(ctx, `{"tags":[]}`))
			require.NoError(t, w.Close())

			r, err := parquet.NewReader[listRow](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, r.Close()) }()
			require.Equal(t, []string{"tags", "list", "element"}, r.Footer().RowGroups[0].Columns[0].MetaData.PathInSchema)
			var rows []listRow
			for row, err := range r.Rows(ctx) {
				require.NoError(t, err)
				rows = append(rows, row)
			}
			require.Equal(t, []listRow{{Tags: []int32{1, 2}}, {Tags: []int32{}}}, rows)

			jr, err := parquet.NewReader[any](ctx, bytes.NewReader(out.Bytes()), int64(out.Len()))
			require.NoError(t, err)
			defer func() { require.NoError(t, jr.Close()) }()
			require.NoError(t, jr.SetSchemaFromJSON(jsonSchema))
			var values []any
			for row, err := range jr.Rows(ctx) {
				require.NoError(t, err)
				values = append(values, row)
			}
			got, err := json.Marshal(values)
			require.NoError(t, err)
			require.JSONEq(t, `[{"tags":[1,2]},{"tags":[]}]`, string(got))
		})
	}
}

func TestJSONWriterRejectsTrailingData(t *testing.T) {
	for _, enforceUTF8 := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			ctx := context.Background()
			var out bytes.Buffer
			w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out, parquet.WithEnforceUTF8(enforceUTF8))
			require.NoError(t, err)

			// Trailing JSON whitespace is accepted.
			require.NoError(t, w.Write(ctx, "{\"id\":1,\"name\":\"a\"} \t\r\n"))

			for _, bad := range []any{
				`{"id":3,"name":"x"}{"id":4,"name":"y"}`,
				`{"id":3,"name":"x"} trailing`,
				[]byte(`{"id":3,"name":"x"} null`),
				[]byte(`{"id":3,"name":"x"},`),
			} {
				var rowErr *parquet.RowError
				require.ErrorAs(t, w.Write(ctx, bad), &rowErr)
				require.Equal(t, int64(1), rowErr.Row)

				decoded, err := w.Decode(bad)
				require.Error(t, err)
				require.Nil(t, decoded)
			}

			// Writer remains usable after rejecting trailing-data rows.
			decoded, err := w.Decode("{\"id\":2,\"name\":\"b\"}\n")
			require.NoError(t, err)
			require.NoError(t, w.Write(ctx, decoded))
			require.NoError(t, w.Close())
			require.Equal(t, []testRow{{ID: 1, Name: "a"}, {ID: 2, Name: "b"}}, readTestRows(t, out.Bytes()))
		})
	}
}

func TestJSONWriterDecodeParallelAndParity(t *testing.T) {
	richSchema := `{"Tag":"name=root","Fields":[` +
		`{"Tag":"name=id, type=INT64"},` +
		`{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"},` +
		`{"Tag":"name=amount, type=INT64, convertedtype=DECIMAL, scale=2, precision=18"},` +
		`{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element, type=INT32"}]},` +
		`{"Tag":"name=meta, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32"}]}` +
		`]}`

	const numRows = 64
	validRows := make([]string, numRows)
	for i := range numRows {
		if i%3 == 0 {
			validRows[i] = fmt.Sprintf(`{"id":%d,"name":null,"amount":"%d.25","tags":[],"meta":{}}`, i, i)
		} else {
			validRows[i] = fmt.Sprintf(`{"id":%d,"name":"user-%d","amount":"%d.50","tags":[%d,%d],"meta":{"k":%d}}`, i, i, i, i, i+1, i)
		}
	}

	invalidRows := []any{
		nil,
		`{"id":1`,
		`{"id":1,"name":"a","amount":"1.00","tags":[],"meta":{}} trailing`,
		`{"id":1,"name":"a","amount":"1.00","tags":[],"meta":{}}{"id":2}`,
		`{"id":"bad","name":"a","amount":"1.00","tags":[],"meta":{}}`,
		`{"name":"missing-required-id","amount":"1.00","tags":[],"meta":{}}`,
		"{\"id\":1,\"name\":\"bad\xffutf8\",\"amount\":\"1.00\",\"tags\":[],\"meta\":{}}",
	}

	for _, enforceUTF8 := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			ctx := context.Background()
			opts := []parquet.WriterOption{
				parquet.WithEnforceUTF8(enforceUTF8),
				parquet.WithFlushThreshold(512),
				parquet.WithNP(2),
			}

			var directBuf, decodeBuf bytes.Buffer
			directWriter, err := parquet.NewJSONWriter(ctx, richSchema, &directBuf, opts...)
			require.NoError(t, err)
			decodeWriter, err := parquet.NewJSONWriter(ctx, richSchema, &decodeBuf, opts...)
			require.NoError(t, err)

			// Both paths reject the exact same invalid rows.
			for _, bad := range invalidRows {
				directErr := directWriter.Write(ctx, bad)
				_, decodeErr := decodeWriter.Decode(bad)
				if directErr == nil {
					require.NoError(t, decodeErr)
					// Keep row counts aligned for the non-strict invalid UTF-8 case.
					decoded, err := decodeWriter.Decode(bad)
					require.NoError(t, err)
					require.NoError(t, decodeWriter.Write(ctx, decoded))
				} else {
					require.Error(t, decodeErr)
				}
			}

			// Decode valid rows concurrently across workers, then write in order.
			decodedRows := make([]*parquet.JSONRow, numRows)
			decodeErrs := make([]error, numRows)
			var wg sync.WaitGroup
			for worker := range 4 {
				wg.Add(1)
				go func(start int) {
					defer wg.Done()
					for i := start; i < numRows; i += 4 {
						decodedRows[i], decodeErrs[i] = decodeWriter.Decode(validRows[i])
					}
				}(worker)
			}
			wg.Wait()
			for i := range numRows {
				require.NoError(t, decodeErrs[i], "row %d", i)
			}

			for i := range numRows {
				require.NoError(t, directWriter.Write(ctx, validRows[i]))
				require.NoError(t, decodeWriter.Write(ctx, decodedRows[i]))
			}
			require.NoError(t, directWriter.Close())
			require.NoError(t, decodeWriter.Close())

			require.Equal(t, directBuf.Bytes(), decodeBuf.Bytes())
		})
	}
}

func TestJSONWriterDecodeEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("buffer_reuse_and_rewrite_same_row", func(t *testing.T) {
		var out bytes.Buffer
		w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out)
		require.NoError(t, err)

		buf := []byte(`{"id":1,"name":"original"}`)
		first, err := w.Decode(buf)
		require.NoError(t, err)
		copy(buf, `{"id":9,"name":"MUTATED!"}`)

		// Decode another row to exercise the pooled scratch before writing first.
		second, err := w.Decode(`{"id":2,"name":"second"}`)
		require.NoError(t, err)

		require.NoError(t, w.Write(ctx, first))
		require.NoError(t, w.Write(ctx, first)) // Writing the same JSONRow twice is safe.
		require.NoError(t, w.Write(ctx, second))
		require.NoError(t, w.Close())

		require.Equal(t, []testRow{
			{ID: 1, Name: "original"},
			{ID: 1, Name: "original"},
			{ID: 2, Name: "second"},
		}, readTestRows(t, out.Bytes()))
	})

	t.Run("nil_zero_and_foreign_rows", func(t *testing.T) {
		var out1, out2 bytes.Buffer
		w1, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out1)
		require.NoError(t, err)
		w2, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out2)
		require.NoError(t, err)

		fromW2, err := w2.Decode(`{"id":99,"name":"other"}`)
		require.NoError(t, err)

		var nilRow *parquet.JSONRow
		for _, bad := range []any{nilRow, &parquet.JSONRow{}, parquet.JSONRow{}, fromW2} {
			var rowErr *parquet.RowError
			err := w1.Write(ctx, bad)
			require.ErrorAs(t, err, &rowErr)
			require.Equal(t, int64(0), rowErr.Row)
			require.NotContains(t, err.Error(), "marshal.")
		}

		// Blank rows fail without matching io.EOF so line loops do not stop early.
		for _, blank := range []any{"", "   \t\r\n", []byte("")} {
			_, err := w1.Decode(blank)
			require.Error(t, err)
			require.NotErrorIs(t, err, io.EOF)
			err = w1.Write(ctx, blank)
			require.Error(t, err)
			require.NotErrorIs(t, err, io.EOF)
		}

		// Writer remains usable after rejecting invalid JSONRow arguments.
		okRow, err := w1.Decode(`{"id":1,"name":"ok"}`)
		require.NoError(t, err)
		require.NoError(t, w1.Write(ctx, okRow))
		require.NoError(t, w1.Close())
		require.NoError(t, w2.Close())
		require.Equal(t, []testRow{{ID: 1, Name: "ok"}}, readTestRows(t, out1.Bytes()))
	})
}

func TestJSONWriterDecodeConcurrentRace(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	w, err := parquet.NewJSONWriter(ctx, testRowJSONSchema, &out, parquet.WithEnforceUTF8(true), parquet.WithFlushThreshold(256))
	require.NoError(t, err)

	var stop atomic.Bool
	workerErrs := make([]error, 4)
	workerIters := make([]int64, 4)
	var ready, wg sync.WaitGroup
	ready.Add(4)
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()
	for worker := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			valid := fmt.Sprintf(`{"id":%d,"name":"worker-%d"}`, id, id)
			badUTF8 := "{\"id\":1,\"name\":\"bad\xff\"}"
			badType := `{"id":"not-a-number","name":"x"}`
			badTrailing := `{"id":1,"name":"x"} trailing`
			signaled := false
			signalReady := func() {
				if !signaled {
					signaled = true
					ready.Done()
				}
			}
			defer signalReady()
			for !stop.Load() {
				row, err := w.Decode(valid)
				if err != nil || row == nil {
					workerErrs[id] = fmt.Errorf("valid decode failed: row=%v err=%w", row, err)
					return
				}
				for _, bad := range []string{badUTF8, badType, badTrailing} {
					if _, err := w.Decode(bad); err == nil {
						workerErrs[id] = fmt.Errorf("expected error for %q", bad)
						return
					}
				}
				workerIters[id]++
				signalReady()
			}
		}(worker)
	}

	ready.Wait()
	for i := range 60 {
		raw := fmt.Sprintf(`{"id":%d,"name":"main-%d"}`, i, i)
		switch i % 3 {
		case 0:
			require.NoError(t, w.Write(ctx, raw))
		case 1:
			require.NoError(t, w.Write(ctx, []byte(raw)))
		case 2:
			row, err := w.Decode(raw)
			require.NoError(t, err)
			require.NoError(t, w.Write(ctx, row))
		}
		if i == 30 {
			require.NoError(t, w.Flush(ctx))
		}
	}
	require.NoError(t, w.Close())
	stop.Store(true)
	wg.Wait()
	for i, wErr := range workerErrs {
		require.NoError(t, wErr, "worker %d", i)
		require.Positive(t, workerIters[i], "worker %d", i)
	}

	// Decode after Close still succeeds; Write on closed writer returns ErrWriterClosed.
	afterClose, err := w.Decode(`{"id":100,"name":"after"}`)
	require.NoError(t, err)
	require.ErrorIs(t, w.Write(ctx, afterClose), parquet.ErrWriterClosed)
}

func makeWide50ColJSONFixture(numRows int) (string, []string) {
	const numCols = 50
	fields := make([]string, numCols)
	for i := range numCols {
		switch i % 4 {
		case 0:
			fields[i] = fmt.Sprintf(`{"Tag":"name=c%d, type=INT64"}`, i)
		case 1:
			fields[i] = fmt.Sprintf(`{"Tag":"name=c%d, type=BYTE_ARRAY, convertedtype=UTF8"}`, i)
		case 2:
			fields[i] = fmt.Sprintf(`{"Tag":"name=c%d, type=DOUBLE"}`, i)
		case 3:
			fields[i] = fmt.Sprintf(`{"Tag":"name=c%d, type=INT64, convertedtype=DECIMAL, scale=2, precision=18"}`, i)
		}
	}
	schema := `{"Tag":"name=root","Fields":[` + strings.Join(fields, ",") + `]}`
	rows := make([]string, numRows)
	parts := make([]string, numCols)
	for r := range numRows {
		for i := range numCols {
			switch i % 4 {
			case 0:
				parts[i] = fmt.Sprintf(`"c%d":%d`, i, r*100+i)
			case 1:
				parts[i] = fmt.Sprintf(`"c%d":"value-%d-%d"`, i, r, i)
			case 2:
				parts[i] = fmt.Sprintf(`"c%d":%d.25`, i, r+i)
			case 3:
				parts[i] = fmt.Sprintf(`"c%d":"%d.%02d"`, i, r+i, r%100)
			}
		}
		rows[r] = "{" + strings.Join(parts, ",") + "}"
	}
	return schema, rows
}

func benchmarkJSONWriterParallelDecode(b *testing.B, ctx context.Context, schema string, rows []string, workers int) {
	b.ReportAllocs()
	for b.Loop() {
		w, err := parquet.NewJSONWriter(ctx, schema, io.Discard, parquet.WithNP(int64(workers)))
		if err != nil {
			b.Fatal(err)
		}
		decoded := make([]*parquet.JSONRow, len(rows))
		errs := make([]error, len(rows))
		var wg sync.WaitGroup
		for worker := range workers {
			start := worker * len(rows) / workers
			end := (worker + 1) * len(rows) / workers
			wg.Add(1)
			go func(start, end int) {
				defer wg.Done()
				for i := start; i < end; i++ {
					decoded[i], errs[i] = w.Decode(rows[i])
				}
			}(start, end)
		}
		wg.Wait()
		for i, r := range decoded {
			if errs[i] != nil {
				b.Fatal(errs[i])
			}
			if err := w.Write(ctx, r); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkJSONWriterSerial(b *testing.B, ctx context.Context, schema string, rows []string, workers int, useDecode bool) {
	b.ReportAllocs()
	for b.Loop() {
		w, err := parquet.NewJSONWriter(ctx, schema, io.Discard, parquet.WithNP(int64(workers)))
		if err != nil {
			b.Fatal(err)
		}
		for _, row := range rows {
			var input any = row
			if useDecode {
				decoded, err := w.Decode(row)
				if err != nil {
					b.Fatal(err)
				}
				input = decoded
			}
			if err := w.Write(ctx, input); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkJSONWriterWide50Cols(b *testing.B) {
	schema, rows := makeWide50ColJSONFixture(1000)
	ctx := context.Background()
	workers := max(runtime.GOMAXPROCS(0), 2)

	b.Run("Write_serial", func(b *testing.B) {
		benchmarkJSONWriterSerial(b, ctx, schema, rows, workers, false)
	})
	b.Run("DecodeAndWrite_serial", func(b *testing.B) {
		benchmarkJSONWriterSerial(b, ctx, schema, rows, workers, true)
	})
	b.Run("DecodeAndWrite_parallel", func(b *testing.B) {
		benchmarkJSONWriterParallelDecode(b, ctx, schema, rows, workers)
	})
}
