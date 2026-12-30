package marshal

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

func TestRowEncoderAppendJSON(t *testing.T) {
	jsonSchema := `{
		"Tag": "name=root",
		"Fields": [
			{"Tag": "name=id, type=INT32"},
			{"Tag": "name=name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"},
			{"Tag": "name=code, type=FIXED_LEN_BYTE_ARRAY, length=4, repetitiontype=OPTIONAL"}
		]
	}`
	sh, err := schema.NewSchemaHandlerFromJSON(jsonSchema)
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	require.NoError(t, re.AppendJSON(`{"id":1,"name":"alice","code":"QUJDRA=="}`))
	require.NoError(t, re.AppendJSON(`{"id":2}`))

	// Errors roll back cleanly: bad JSON, missing required field, wrong FLBA length, bad UTF-8.
	require.Error(t, re.AppendJSON(`{"id":`))
	require.Error(t, re.AppendJSON(`{"name":"missing-id"}`))
	require.Error(t, re.AppendJSON(`{"id":3,"code":"QQ=="}`))
	require.Error(t, re.AppendJSON("{\"id\":4,\"name\":\"A\xffB\"}", types.WithEnforceUTF8(true)))

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(2), n)
	for _, tbl := range got {
		require.Len(t, tbl.Values, 2)
	}

	// Zero-column JSON schema.
	zSH, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[]}`)
	require.NoError(t, err)
	zRE, err := NewRowEncoder(zSH)
	require.NoError(t, err)
	require.NoError(t, zRE.AppendJSON(`{}`))
	require.Equal(t, int64(1), zRE.BufferedBytes())
}

func TestRowEncoderAppendJSONRollsBackRepeatedVariant(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=r, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"},
		{"Tag":"name=g, repetitiontype=REPEATED","Fields":[
			{"Tag":"name=v, type=VARIANT, logicaltype=VARIANT, repetitiontype=REPEATED"},
			{"Tag":"name=f, type=FIXED_LEN_BYTE_ARRAY, length=2"}]}]}`)
	require.NoError(t, err)
	got, err := NewRowEncoder(sh)
	require.NoError(t, err)
	want, err := NewRowEncoder(sh)
	require.NoError(t, err)
	same := func() {
		t.Helper()
		require.Equal(t, want.NumRows(), got.NumRows())
		require.Equal(t, want.BufferedBytes(), got.BufferedBytes())
		for leaf, tbl := range want.Tables() {
			require.Equal(t, tbl.Values, got.Tables()[leaf].Values, "values of %s", tbl.Path)
			require.Equal(t, tbl.DefinitionLevels, got.Tables()[leaf].DefinitionLevels, "DL of %s", tbl.Path)
			require.Equal(t, tbl.RepetitionLevels, got.Tables()[leaf].RepetitionLevels, "RL of %s", tbl.Path)
		}
	}
	for _, row := range []string{
		`{"r":[1,{"a":2}],"g":[{"v":[3,null],"f":"AQI="}]}`,
		`{"r":[],"g":[{"v":[],"f":"AwQ="},{"v":[[4]],"f":"BQY="}]}`,
	} {
		require.NoError(t, got.AppendJSON(row))
		require.NoError(t, want.AppendJSON(row))
	}
	// The first element of g is written whole before the second fails, so the VARIANT columns hold part of the row.
	require.ErrorContains(t, got.AppendJSON(`{"r":[5],"g":[{"v":[6,{"b":7}],"f":"BwA="},{"v":[8],"f":"AQID"}]}`), "column length is 2")
	same()
	const last = `{"r":[null],"g":[{"v":[9],"f":"CQA="}]}`
	require.NoError(t, got.AppendJSON(last))
	require.NoError(t, want.AppendJSON(last))
	same()
}

func TestAppendJSONReusesDecoderAfterFailedRows(t *testing.T) {
	const mapSchema = `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[%s,{"Tag":"name=value, type=INT32"}]}]}`
	nested := func(x int, inner string) string {
		return fmt.Sprintf(`{"entries":{%q:%d}}`, fmt.Sprintf(`{"x":%d,"m":%s}`, x, inner), x)
	}
	// state names the decoder the encoder holds and each of its trackers, to compare across rows.
	state := func(re *RowEncoder) (*strictJSONDecoder, map[int32]*mapKeyTracker) {
		return re.jsonDecoder.strict, maps.Clone(re.jsonDecoder.keyTrackers)
	}
	for _, enforceUTF8 := range []bool{false, true} {
		opts := []types.ValueOption{types.WithEnforceUTF8(enforceUTF8)}
		t.Run(fmt.Sprintf("scalar/enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			sch, err := schema.NewSchemaHandlerFromJSON(fmt.Sprintf(mapSchema, `{"Tag":"name=key, type=DOUBLE"}`))
			require.NoError(t, err)
			re, err := NewRowEncoder(sch, opts...)
			require.NoError(t, err)
			require.NoError(t, re.AppendJSON(`{"entries":{"1":1,"2":2}}`, opts...))
			strict, trackers := state(re)
			require.Len(t, trackers, 1)
			require.Equal(t, enforceUTF8, strict != nil)
			require.ErrorContains(t, re.AppendJSON(`{"entries":{"3":3,"3.0":4}}`, opts...), `duplicate MAP key: "3" and "3.0"`)
			require.Error(t, re.AppendJSON(`{"entries":{"4":4,"5":"five"}}`, opts...))
			// Keys the failed rows wrote are gone from the tracker as well as from the tables.
			require.NoError(t, re.AppendJSON(`{"entries":{"3":30,"4":40}}`, opts...))
			lastStrict, lastTrackers := state(re)
			require.Same(t, strict, lastStrict, "rows share the strict decoder")
			for index, tracker := range trackers {
				require.Same(t, tracker, lastTrackers[index], "rows share the tracker")
			}

			keys := tableAt(t, sch, re.Tables(), "entries", "key_value", "key")
			values := tableAt(t, sch, re.Tables(), "entries", "key_value", "value")
			var rows []map[float64]int32
			for i, rl := range keys.RepetitionLevels {
				if rl == 0 {
					rows = append(rows, map[float64]int32{})
				}
				rows[len(rows)-1][keys.Values[i].(float64)] = values.Values[i].(int32)
			}
			require.Equal(t, []map[float64]int32{{1: 1, 2: 2}, {3: 30, 4: 40}}, rows)
		})
		t.Run(fmt.Sprintf("nested/enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			const key = `{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"},{"Tag":"name=m, type=MAP","Fields":[{"Tag":"name=key, type=DOUBLE"},{"Tag":"name=value, type=INT64"}]}]}`
			sch, err := schema.NewSchemaHandlerFromJSON(fmt.Sprintf(mapSchema, key))
			require.NoError(t, err)
			re, err := NewRowEncoder(sch, opts...)
			require.NoError(t, err)
			first := nested(1, `{"0":0,"1":1}`)
			require.NoError(t, re.AppendJSON(first, opts...))
			strict, inner := state(re)
			require.Len(t, inner, 1, "one outer entry leaves only the inner MAP tracked")
			// One fails inside a key's MAP, the other after its keys' MAPs were written and sorted.
			require.ErrorContains(t, re.AppendJSON(nested(2, `{"5":0,"5.0":1}`), opts...), `duplicate MAP key: "5" and "5.0"`)
			x3, x4 := `{"x":3,"m":{"0":0,"1":1}}`, `{"x":4,"m":{"1":1,"0":0}}`
			twice := fmt.Sprintf(`{"entries":{%q:3,%q:4}}`, x3, `{"m":{"1":1,"0":0},"x":3}`)
			require.ErrorContains(t, re.AppendJSON(twice, opts...), "duplicate MAP key")
			// The outer tracker saw x3 in the failed row and must not still hold it.
			last := fmt.Sprintf(`{"entries":{%q:3,%q:4}}`, x3, x4)
			require.NoError(t, re.AppendJSON(last, opts...))
			lastStrict, lastTrackers := state(re)
			require.Same(t, strict, lastStrict, "rows share the strict decoder")
			require.Len(t, lastTrackers, 2)
			for index, tracker := range inner {
				require.Same(t, tracker, lastTrackers[index], "rows share the inner tracker")
			}

			// The outer entries keep Go map order, so their columns are compared as sets of paired values.
			fresh, err := NewRowEncoder(sch, opts...)
			require.NoError(t, err)
			require.NoError(t, fresh.AppendJSON(first, opts...))
			require.NoError(t, fresh.AppendJSON(last, opts...))
			for i, want := range fresh.Tables() {
				got := re.Tables()[i]
				require.ElementsMatch(t, want.Values, got.Values, "column %d", i)
				require.Equal(t, want.DefinitionLevels, got.DefinitionLevels, "column %d", i)
				require.Equal(t, want.RepetitionLevels, got.RepetitionLevels, "column %d", i)
			}
			xs := tableAt(t, sch, re.Tables(), "entries", "key_value", "key", "x").Values
			values := tableAt(t, sch, re.Tables(), "entries", "key_value", "value").Values
			for i, x := range xs {
				require.Equal(t, int32(x.(int64)), values[i], "entry %d keeps its value", i)
			}
		})
	}
}

func TestAppendJSONRecoversFromDecodeErrors(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=s, type=BYTE_ARRAY, convertedtype=UTF8"}]}`)
	require.NoError(t, err)
	const (
		accepted = iota
		rejected
		rejectedWhenStrict // and otherwise read as U+FFFD
	)
	// Rows alternate between string and []byte, and each failing one is followed by a good one.
	rows := []struct {
		row   any
		fate  int
		value string
	}{
		{`{"s":"a"}`, accepted, "a"},
		{`{"s":`, rejected, ""},
		{[]byte(`{"s":"b"}`), accepted, "b"},
		{[]byte("{\"s\":\"\xff\"}"), rejectedWhenStrict, "\uFFFD"},
		{`{"s":"c"}`, accepted, "c"},
		{`{"s":"\ud800"}`, rejectedWhenStrict, "\uFFFD"},
		{[]byte(`{"s":"d"}`), accepted, "d"},
	}
	for _, enforceUTF8 := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforceUTF8=%v", enforceUTF8), func(t *testing.T) {
			opts := []types.ValueOption{types.WithEnforceUTF8(enforceUTF8)}
			re, err := NewRowEncoder(sch, opts...)
			require.NoError(t, err)
			var want []any
			for i, tc := range rows {
				err := re.AppendJSON(tc.row, opts...)
				if tc.fate == rejected || (tc.fate == rejectedWhenStrict && enforceUTF8) {
					require.ErrorContains(t, err, "decode JSON row", "row %d", i)
				} else {
					require.NoError(t, err, "row %d", i)
					want = append(want, tc.value)
				}
				require.Zero(t, re.jsonDecoder.text.Size(), "row %d is released", i)
				require.Zero(t, re.jsonDecoder.data.Size(), "row %d is released", i)
			}
			require.Equal(t, want, tableAt(t, sch, re.Tables(), "s").Values)
		})
	}
}

func TestAppendJSONLargeRowsUseOwnDecoder(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key","Fields":[{"Tag":"name=x, type=INT64"}]},{"Tag":"name=value, type=INT32"}]}]}`)
	require.NoError(t, err)
	opts := []types.ValueOption{types.WithEnforceUTF8(true)}
	re, err := NewRowEncoder(sch, opts...)
	require.NoError(t, err)
	require.NoError(t, re.AppendJSON(fmt.Sprintf(`{"entries":{%q:1,%q:2}}`, `{"x":1}`, `{"x":2}`), opts...))
	strict, trackers := re.jsonDecoder.strict, maps.Clone(re.jsonDecoder.keyTrackers)
	require.Len(t, trackers, 1)

	// Key names hold fields the schema skips, so a row past the limit is mostly names.
	skipped := strings.Repeat("z", jsonReuseLimit)
	name := func(x int) string { return fmt.Sprintf(`{"x":%d,"skipped":%q}`, x, skipped) }
	large := fmt.Sprintf(`{"entries":{%q:3,%q:4}}`, name(3), name(4))
	require.NoError(t, re.AppendJSON(large, opts...))
	require.ErrorContains(t, re.AppendJSON(fmt.Sprintf(`{"entries":{%q:5,%q:6}}`, name(5), name(5)+" "), opts...), "duplicate MAP key")
	require.Same(t, strict, re.jsonDecoder.strict, "large rows leave the kept decoder alone")
	require.Len(t, re.jsonDecoder.keyTrackers, len(trackers))
	for index, tracker := range trackers {
		require.Same(t, tracker, re.jsonDecoder.keyTrackers[index])
		names := slices.Collect(maps.Values(tracker.values))
		require.NotEmpty(t, names)
		for _, kept := range append(names, slices.Collect(maps.Values(tracker.seen))...) {
			require.Less(t, len(kept), len(skipped), "a large row's key names are not kept")
		}
	}
	require.EqualValues(t, 2, re.NumRows())

	at := func(n int) any { return strings.Repeat(" ", n) }
	require.Same(t, &re.jsonDecoder, re.jsonDecoderFor(at(jsonReuseLimit)))
	require.NotSame(t, &re.jsonDecoder, re.jsonDecoderFor(at(jsonReuseLimit+1)))
	require.NotSame(t, &re.jsonDecoder, re.jsonDecoderFor([]byte(strings.Repeat(" ", jsonReuseLimit+1))))
}

func TestRowEncoderDecodeJSON(t *testing.T) {
	t.Run("flat_nested_empty_list_and_zero_columns", func(t *testing.T) {
		tests := []struct {
			name   string
			schema string
			rows   []string
		}{
			{
				name:   "flat",
				schema: `{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"}]}`,
				rows:   []string{`{"id":1,"name":"alice"}`, `{"id":2,"name":null}`, `{"id":3}`},
			},
			{
				name:   "single_optional_empty_list",
				schema: `{"Tag":"name=root","Fields":[{"Tag":"name=tags, type=LIST, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=element, type=INT32"}]}]}`,
				rows:   []string{`{"tags":[]}`, `{"tags":null}`, `{}`},
			},
			{
				name: "nested_list_and_map",
				schema: `{"Tag":"name=root","Fields":[` +
					`{"Tag":"name=id, type=INT64"},` +
					`{"Tag":"name=tags, type=LIST","Fields":[{"Tag":"name=element, type=INT32"}]},` +
					`{"Tag":"name=meta, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT64"}]}` +
					`]}`,
				rows: []string{
					`{"id":1,"tags":[10,20],"meta":{"a":1}}`,
					`{"id":2,"tags":[],"meta":{}}`,
					`{"id":3,"tags":[30],"meta":{"b":2}}`,
				},
			},
			{
				name:   "zero_columns",
				schema: `{"Tag":"name=root","Fields":[]}`,
				rows:   []string{`{}`, `{"ignored":1}`},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				sh, err := schema.NewSchemaHandlerFromJSON(tc.schema)
				require.NoError(t, err)
				direct, err := NewRowEncoder(sh)
				require.NoError(t, err)
				viaDecode, err := NewRowEncoder(sh)
				require.NoError(t, err)

				for _, row := range tc.rows {
					require.NoError(t, direct.AppendJSON(row))
					decoded, err := viaDecode.DecodeJSON(row)
					require.NoError(t, err)
					require.NoError(t, viaDecode.AppendDecodedJSON(decoded))
				}

				require.Equal(t, direct.NumRows(), viaDecode.NumRows())
				require.Equal(t, direct.BufferedBytes(), viaDecode.BufferedBytes())
				for i := range direct.Tables() {
					require.Equal(t, direct.Tables()[i].Values, viaDecode.Tables()[i].Values)
					require.Equal(t, direct.Tables()[i].DefinitionLevels, viaDecode.Tables()[i].DefinitionLevels)
					require.Equal(t, direct.Tables()[i].RepetitionLevels, viaDecode.Tables()[i].RepetitionLevels)
				}
			})
		}
	})

	t.Run("pack_empty_tables_does_not_panic", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"}]}`)
		require.NoError(t, err)
		re, err := NewRowEncoder(sh)
		require.NoError(t, err)

		row := packJSONRow(re.jsonOwnerID, []*layout.TableBuffer{{}}, 0)
		require.NoError(t, re.AppendDecodedJSON(row))
		require.Empty(t, re.Tables()[0].Values)
		require.EqualValues(t, 1, re.NumRows())
	})

	t.Run("large_row_above_reuse_limit", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=s, type=BYTE_ARRAY, convertedtype=UTF8"}]}`)
		require.NoError(t, err)
		re, err := NewRowEncoder(sh)
		require.NoError(t, err)

		big := strings.Repeat("a", jsonReuseLimit+128)
		decoded, err := re.DecodeJSON(`{"s":"` + big + `"}`)
		require.NoError(t, err)
		require.NoError(t, re.AppendDecodedJSON(decoded))
		require.Equal(t, []any{big}, re.Tables()[0].Values)
	})

	t.Run("ownership_and_errors", func(t *testing.T) {
		sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[{"Tag":"name=id, type=INT64"},{"Tag":"name=name, type=BYTE_ARRAY, convertedtype=UTF8"}]}`)
		require.NoError(t, err)
		re1, err := NewRowEncoder(sh)
		require.NoError(t, err)
		re2, err := NewRowEncoder(sh)
		require.NoError(t, err)

		// Decode rejects invalid rows without affecting encoder state or matching io.EOF.
		_, err = re1.DecodeJSON(nil)
		require.ErrorContains(t, err, "cannot write nil row")
		_, err = re1.DecodeJSON(42)
		require.ErrorContains(t, err, "string or []byte")
		_, err = re1.DecodeJSON("")
		require.Error(t, err)
		require.NotErrorIs(t, err, io.EOF)
		_, err = re1.DecodeJSON("   ", types.WithEnforceUTF8(true))
		require.Error(t, err)
		require.NotErrorIs(t, err, io.EOF)
		_, err = re1.DecodeJSON(`{"id":1,"name":"a"} trailing`)
		require.Error(t, err)
		_, err = re1.DecodeJSON(`{"id":null,"name":"a"}`)
		require.ErrorContains(t, err, "REQUIRED")
		require.EqualValues(t, 0, re1.NumRows())

		// AppendDecodedJSON rejects nil, zero-value, and foreign rows.
		require.ErrorContains(t, re1.AppendDecodedJSON(nil), "cannot write nil row")
		require.ErrorContains(t, re1.AppendDecodedJSON(&JSONRow{}), "does not belong")

		from2, err := re2.DecodeJSON(`{"id":1,"name":"a"}`)
		require.NoError(t, err)
		require.ErrorContains(t, re1.AppendDecodedJSON(from2), "does not belong")

		// Mutating input buffer and decoding another row does not corrupt an earlier JSONRow.
		buf := []byte(`{"id":1,"name":"first-value"}`)
		first, err := re1.DecodeJSON(buf)
		require.NoError(t, err)
		copy(buf, `{"id":9,"name":"MUTATEDXXXX"}`)
		second, err := re1.DecodeJSON(`{"id":2,"name":"second-value"}`)
		require.NoError(t, err)

		require.NoError(t, re1.AppendDecodedJSON(first))
		require.NoError(t, re1.AppendDecodedJSON(second))
		require.Equal(t, []any{int64(1), int64(2)}, re1.Tables()[0].Values)
		require.Equal(t, []any{"first-value", "second-value"}, re1.Tables()[1].Values)
	})
}

// BenchmarkAppendJSON writes 1,000 rows per op of 20 string fields (flat) or a 20-entry MAP (map).
func BenchmarkAppendJSON(b *testing.B) {
	var fields, props, entries []string
	for i := range 20 {
		fields = append(fields, fmt.Sprintf(`{"Tag":"name=f%d, type=BYTE_ARRAY, convertedtype=UTF8"}`, i))
		props = append(props, fmt.Sprintf(`"f%d":"value-%d"`, i, i))
		entries = append(entries, fmt.Sprintf(`"key%d":%d`, i, i))
	}
	for _, tc := range []struct{ name, schema, row string }{
		{"flat", `{"Tag":"name=root","Fields":[` + strings.Join(fields, ",") + `]}`, `{` + strings.Join(props, ",") + `}`},
		{"map", `{"Tag":"name=root","Fields":[{"Tag":"name=entries, type=MAP","Fields":[{"Tag":"name=key, type=BYTE_ARRAY, convertedtype=UTF8"},{"Tag":"name=value, type=INT32"}]}]}`, `{"entries":{` + strings.Join(entries, ",") + `}}`},
	} {
		for _, enforceUTF8 := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/enforceUTF8=%v", tc.name, enforceUTF8), func(b *testing.B) {
				sch, err := schema.NewSchemaHandlerFromJSON(tc.schema)
				require.NoError(b, err)
				opts := []types.ValueOption{types.WithEnforceUTF8(enforceUTF8)}
				re, err := NewRowEncoder(sch, opts...)
				require.NoError(b, err)
				b.ReportAllocs()
				for b.Loop() {
					for range 1000 {
						if err := re.AppendJSON(tc.row, opts...); err != nil {
							b.Fatal(err)
						}
					}
					re.Reset()
				}
			})
		}
	}
}
