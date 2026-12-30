package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/schema"
)

func TestRowEncoderAppendCSV(t *testing.T) {
	md := []string{
		"name=b, type=BOOLEAN",
		"name=i32, type=INT32",
		"name=i64, type=INT64",
		"name=f32, type=FLOAT",
		"name=f64, type=DOUBLE",
		"name=s, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL",
		"name=flba, type=FIXED_LEN_BYTE_ARRAY, length=4",
		"name=small, type=INT32, convertedtype=INT_8",
		"name=unk, type=INT32, logicaltype=UNKNOWN, repetitiontype=OPTIONAL",
	}
	sh, err := schema.NewSchemaHandlerFromMetadata(md)
	require.NoError(t, err)
	re, err := NewRowEncoder(sh)
	require.NoError(t, err)

	require.NoError(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1.5), 2.5, "ok", "ABCD", int32(5), nil}))
	require.NoError(t, re.AppendCSV([]any{false, int32(2), int64(3), float32(2.5), 3.5, []byte("bytes"), []byte("EFGH"), int8(6), nil}))
	require.NoError(t, re.AppendCSV([]any{true, int32(3), int64(4), float32(3.5), 4.5, nil, "IJKL", int32(7), nil}))

	// Error paths roll back cleanly.
	require.Error(t, re.AppendCSV([]any{true}))                                                                 // wrong width
	require.Error(t, re.AppendCSV([]any{nil, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(1), nil})) // REQUIRED nil
	require.EqualError(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(1), int32(1)}), "UNKNOWN column unk must have nil value, got non-nil")
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "BAD", int32(1), nil}))       // bad string FLBA width
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, []byte("X"), int32(1), nil})) // bad []byte FLBA width
	require.Error(t, re.AppendCSV([]any{true, "bad", int64(2), float32(1), 2.0, nil, "ABCD", int32(1), nil}))         // bad int32
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, "ABCD", int32(999), nil}))    // INT_8 overflow
	type myStr string
	require.Error(t, re.AppendCSV([]any{true, int32(1), int64(2), float32(1), 2.0, nil, myStr("X"), int32(1), nil})) // fallback FLBA width

	got, n := re.Tables(), re.NumRows()
	require.Equal(t, int64(3), n)
	for _, tbl := range got {
		require.Len(t, tbl.Values, 3)
	}

	// Zero-column CSV schema.
	zSH, err := schema.NewSchemaHandlerFromMetadata(nil)
	require.NoError(t, err)
	zRE, err := NewRowEncoder(zSH)
	require.NoError(t, err)
	require.NoError(t, zRE.AppendCSV(nil))
	require.Equal(t, int64(1), zRE.BufferedBytes())
}

func TestRowEncoderAppendCSVByteSlices(t *testing.T) {
	sch, err := schema.NewSchemaHandlerFromJSON(`{"Tag": "name=parquet_go_root", "Fields": [
		{"Tag": "name=binary, type=BYTE_ARRAY"},
		{"Tag": "name=fixed, type=FIXED_LEN_BYTE_ARRAY, length=2"},
		{"Tag": "name=int96, type=INT96"},
		{"Tag": "name=age, type=INT32"}
	]}`)
	require.NoError(t, err)
	re, err := NewRowEncoder(sch)
	require.NoError(t, err)

	require.NoError(t, re.AppendCSV([]any{[]byte{0x00, 0xff}, []byte{0xfe, 0x01}, make([]byte, 12), int32(1)}))
	column := func(name string) any {
		return tableAt(t, sch, re.Tables(), name).Values[0]
	}
	require.Equal(t, "\x00\xff", column("binary"))
	require.Equal(t, "\xfe\x01", column("fixed"))
	require.Equal(t, string(make([]byte, 12)), column("int96"))
	// Only byte-backed columns take a byte slice.
	require.ErrorContains(t, re.AppendCSV([]any{[]byte{0}, []byte{0, 0}, make([]byte, 12), []byte{1}}), "convert value for age")
}

func TestRowEncoderReusesDictionaryColumn(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromMetadata([]string{"name=value, type=BYTE_ARRAY, encoding=PLAIN_DICTIONARY, repetitiontype=OPTIONAL"})
	require.NoError(t, err)
	enc, err := NewRowEncoder(sh)
	require.NoError(t, err)
	require.NoError(t, enc.AppendCSV([]any{"present"}))
	levels := enc.Tables()[0].DefinitionLevels
	enc.Reset()
	require.NoError(t, enc.AppendCSV([]any{nil}))
	require.Equal(t, []int32{1}, levels)
	require.Equal(t, []int32{0}, enc.Tables()[0].DefinitionLevels)
	require.Error(t, enc.AppendJSON(nil))
	var missing any
	require.Error(t, enc.Append(&missing))
}
