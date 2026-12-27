package types

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestParseVariantMetadata(t *testing.T) {
	t.Run("sorted", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"a", "b", "c"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)
		require.True(t, dict.sorted)

		id, ok := dict.fieldID("b")
		require.True(t, ok)
		require.Equal(t, uint32(1), id)
		require.Nil(t, dict.nameToID, "sorted hit should not allocate fallback map")

		_, ok = dict.fieldID("missing")
		require.False(t, ok)
	})

	t.Run("unsorted_and_duplicate_strings", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"z", "a", "m", "a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)
		require.False(t, dict.sorted)

		id, ok := dict.fieldID("a")
		require.True(t, ok)
		require.Equal(t, uint32(1), id)

		id, ok = dict.fieldID("z")
		require.True(t, ok)
		require.Equal(t, uint32(0), id)
	})

	t.Run("misflagged_sorted_bit_falls_back", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"z", "a"})
		meta[0] |= 0x10 // Claim sorted even though dictionary is reversed.
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		id, ok := dict.fieldID("z")
		require.True(t, ok)
		require.Equal(t, uint32(0), id)
		id, ok = dict.fieldID("a")
		require.True(t, ok)
		require.Equal(t, uint32(1), id)
	})

	t.Run("invalid_metadata", func(t *testing.T) {
		_, err := ParseVariantMetadata([]byte{0x02, 0x00, 0x00})
		require.ErrorContains(t, err, "unsupported variant metadata version")
	})
}

func TestAssembleVariantObject(t *testing.T) {
	// readFieldIDs extracts the raw field ID order stored in an encoded VARIANT object.
	readFieldIDs := func(t *testing.T, obj []byte) []uint64 {
		t.Helper()
		require.Equal(t, byte(variantBasicTypeObject), obj[0]&0x03)
		vh := obj[0] >> 2
		idSize := int((vh>>2)&0x03) + 1
		offSize := int(vh&0x03) + 1
		layout, err := parseObjectLayout(obj, 0, vh, idSize, offSize)
		require.NoError(t, err)
		return layout.fieldIDs
	}

	t.Run("empty_object", func(t *testing.T) {
		meta := EncodeVariantMetadata(nil)
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		got, err := AssembleVariantObject(dict, nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []byte{0x02, 0x00, 0x00}, got)
	})

	t.Run("preserves_unshredded_scalar_bytes", func(t *testing.T) {
		// Unshredded DATE and UUID scalars in base must survive byte-for-byte without decoding.
		datePrim, err := NewShreddedPrimitive(shreddedColumn(format.Type_INT32, &format.LogicalType{DATE: format.NewDateType()}))
		require.NoError(t, err)
		dateBytes, err := datePrim.Encode(int32(20034))
		require.NoError(t, err)

		uuidCol := shreddedColumn(format.Type_FIXED_LEN_BYTE_ARRAY, &format.LogicalType{UUID: format.NewUUIDType()})
		uuidCol.TypeLength = common.ToPtr(int32(16))
		uuidPrim, err := NewShreddedPrimitive(uuidCol)
		require.NoError(t, err)
		uuidBytes, err := uuidPrim.Encode("\xf2\x4f\x9b\x64\x81\xfa\x49\xd1\xb7\x4e\x8c\x09\xa6\xe3\x1c\x56")
		require.NoError(t, err)

		meta := EncodeVariantMetadata([]string{"a", "b", "d", "u"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		// Base object holds unshredded fields "d" (DATE) and "u" (UUID).
		base := EncodeVariantObject([]uint32{2, 3}, [][]byte{dateBytes, uuidBytes})
		shredded := []VariantField{
			{Name: "b", Value: EncodeVariantString("iceberg")},
			{Name: "a", Value: EncodeVariantNull()},
		}
		shreddedNames := map[string]struct{}{"a": {}, "b": {}}

		got, err := AssembleVariantObject(dict, base, shredded, shreddedNames)
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 1, 2, 3}, readFieldIDs(t, got))

		scalars, err := DecodeVariantScalars(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{
			"a": Variant{Value: EncodeVariantNull()},
			"b": Variant{Value: EncodeVariantString("iceberg")},
			"d": Variant{Value: dateBytes},
			"u": Variant{Value: uuidBytes},
		}, scalars)
	})

	t.Run("missing_shredded_field_shadows_base", func(t *testing.T) {
		// Case 43: b is shredded in schema but absent in this row; base's b must be dropped.
		meta := EncodeVariantMetadata([]string{"a", "b", "c"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		base := EncodeVariantObject([]uint32{1, 2}, [][]byte{EncodeVariantInt32(99), EncodeVariantString("keep")})
		shredded := []VariantField{{Name: "a", Value: EncodeVariantNull()}}
		shreddedNames := map[string]struct{}{"a": {}, "b": {}}

		got, err := AssembleVariantObject(dict, base, shredded, shreddedNames)
		require.NoError(t, err)

		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": nil, "c": "keep"}, decoded)
	})

	t.Run("all_base_fields_shadowed_yields_empty_object", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		base := EncodeVariantObject([]uint32{0}, [][]byte{EncodeVariantInt32(1)})
		got, err := AssembleVariantObject(dict, base, nil, map[string]struct{}{"a": {}})
		require.NoError(t, err)
		require.Equal(t, []byte{0x02, 0x00, 0x00}, got)
	})

	t.Run("nil_or_partial_shredded_names_overrides_present_fields", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"a", "b", "c"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		base := EncodeVariantObject([]uint32{0, 1, 2}, [][]byte{EncodeVariantInt32(1), EncodeVariantInt32(2), EncodeVariantInt32(3)})
		got, err := AssembleVariantObject(dict, base, []VariantField{{Name: "b", Value: EncodeVariantString("override")}}, nil)
		require.NoError(t, err)

		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": int32(1), "b": "override", "c": int32(3)}, decoded)

		// Partial shreddedNames must not mutate the caller's map and must still override b.
		partial := map[string]struct{}{"a": {}}
		got2, err := AssembleVariantObject(dict, base, []VariantField{{Name: "b", Value: EncodeVariantString("override")}}, partial)
		require.NoError(t, err)
		require.Equal(t, map[string]struct{}{"a": {}}, partial)

		decoded2, err := ConvertVariantValue(Variant{Metadata: meta, Value: got2})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"b": "override", "c": int32(3)}, decoded2)
	})

	t.Run("null_base_treated_as_absent", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		got, err := AssembleVariantObject(dict, EncodeVariantNull(), []VariantField{{Name: "a", Value: EncodeVariantInt32(42)}}, map[string]struct{}{"a": {}})
		require.NoError(t, err)
		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": int32(42)}, decoded)

		empty, err := AssembleVariantObject(dict, EncodeVariantNull(), nil, map[string]struct{}{"a": {}})
		require.NoError(t, err)
		require.Equal(t, []byte{0x02, 0x00, 0x00}, empty)
	})

	t.Run("unsorted_dictionary_orders_fields_by_utf8_name", func(t *testing.T) {
		// Unsorted dictionary: 0="中", 1="b", 2="ä", 3="a".
		// UTF-8 byte order: "a"(3) < "b"(1) < "ä"(2) < "中"(0).
		meta := EncodeVariantMetadata([]string{"中", "b", "ä", "a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		base := EncodeVariantObject([]uint32{1, 0}, [][]byte{EncodeVariantInt32(2), EncodeVariantInt32(4)})
		shredded := []VariantField{
			{Name: "ä", Value: EncodeVariantInt32(3)},
			{Name: "a", Value: EncodeVariantInt32(1)},
		}

		got, err := AssembleVariantObject(dict, base, shredded, map[string]struct{}{"a": {}, "ä": {}})
		require.NoError(t, err)
		require.Equal(t, []uint64{3, 1, 2, 0}, readFieldIDs(t, got))

		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": int32(1), "b": int32(2), "ä": int32(3), "中": int32(4)}, decoded)
	})

	t.Run("duplicate_dictionary_strings", func(t *testing.T) {
		// Dictionary repeats "a" (IDs 1 and 3) and "b" (IDs 0 and 2).
		meta := EncodeVariantMetadata([]string{"b", "a", "b", "a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		// Base references "b" via ID 2 and "a" via ID 3; shredded "a" shadows base's ID 3.
		base := EncodeVariantObject([]uint32{3, 2}, [][]byte{EncodeVariantInt32(99), EncodeVariantInt32(20)})
		got, err := AssembleVariantObject(dict, base, []VariantField{{Name: "a", Value: EncodeVariantInt32(10)}}, map[string]struct{}{"a": {}})
		require.NoError(t, err)
		// "a" (ID 1) precedes "b" (ID 2) by UTF-8 name.
		require.Equal(t, []uint64{1, 2}, readFieldIDs(t, got))

		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": int32(10), "b": int32(20)}, decoded)
	})

	t.Run("out_of_order_base_payload_offsets", func(t *testing.T) {
		// Dictionary: 0="a", 1="b", 2="c".
		// Base object stores fields "a" and "c", but places "c"'s bytes before "a"'s bytes.
		meta := EncodeVariantMetadata([]string{"a", "b", "c"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		valA := EncodeVariantString("alpha") // 6 bytes
		valC := EncodeVariantInt32(7)        // 5 bytes
		// Header: basic_type=2, idSize=1, offSize=1 -> 0x02; numElements=2
		// IDs: [0("a"), 2("c")]; offsets: [5, 0, 11]; payload: valC followed by valA.
		base := []byte{0x02, 2, 0, 2, byte(len(valC)), 0, byte(len(valC) + len(valA))}
		base = append(base, valC...)
		base = append(base, valA...)

		got, err := AssembleVariantObject(dict, base, []VariantField{{Name: "b", Value: EncodeVariantBool(true)}}, map[string]struct{}{"b": {}})
		require.NoError(t, err)
		require.Equal(t, []uint64{0, 1, 2}, readFieldIDs(t, got))

		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": "alpha", "b": true, "c": int32(7)}, decoded)
	})

	t.Run("legacy_base_object_layouts", func(t *testing.T) {
		// 1. Legacy 2-byte empty object (0x02, 0x00).
		meta := EncodeVariantMetadata([]string{"a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)
		got, err := AssembleVariantObject(dict, []byte{0x02, 0x00}, []VariantField{{Name: "a", Value: EncodeVariantInt32(1)}}, nil)
		require.NoError(t, err)
		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"a": int32(1)}, decoded)

		// 2. Legacy v3.8.3 swapped widths: 1-byte field ID, 2-byte offset (value > 255 bytes),
		// with header bits swapped (field_id_size_minus_one=1, field_offset_size_minus_one=0).
		names := []string{"big", "shred"}
		meta2 := EncodeVariantMetadata(names)
		dict2, err := ParseVariantMetadata(meta2)
		require.NoError(t, err)

		bigVal := EncodeVariantString(string(make([]byte, 300)))
		// Legacy swapped valueHeader = ((2-1) << 2) | (1-1) = 0x04 -> byte 0x02 | (0x04 << 2) = 0x12.
		legacyBase := []byte{0x12, 1, 0, 0, 0}
		legacyBase = binary.LittleEndian.AppendUint16(legacyBase, uint16(len(bigVal)))
		legacyBase = append(legacyBase, bigVal...)

		got2, err := AssembleVariantObject(dict2, legacyBase, []VariantField{{Name: "shred", Value: EncodeVariantInt32(5)}}, map[string]struct{}{"shred": {}})
		require.NoError(t, err)
		decoded2, err := ConvertVariantValue(Variant{Metadata: meta2, Value: got2})
		require.NoError(t, err)
		require.Equal(t, map[string]any{"big": string(make([]byte, 300)), "shred": int32(5)}, decoded2)
	})

	t.Run("large_object", func(t *testing.T) {
		names := make([]string, 260)
		fields := make([]VariantField, 260)
		for i := range names {
			names[i] = fmt.Sprintf("f%03d", i)
			fields[i] = VariantField{Name: names[i], Value: EncodeVariantInt32(int32(i))}
		}
		meta := EncodeVariantMetadata(names)
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		got, err := AssembleVariantObject(dict, nil, fields, nil)
		require.NoError(t, err)
		decoded, err := ConvertVariantValue(Variant{Metadata: meta, Value: got})
		require.NoError(t, err)
		obj, ok := decoded.(map[string]any)
		require.True(t, ok)
		require.Len(t, obj, 260)
		require.Equal(t, int32(259), obj["f259"])
	})

	t.Run("errors", func(t *testing.T) {
		meta := EncodeVariantMetadata([]string{"a"})
		dict, err := ParseVariantMetadata(meta)
		require.NoError(t, err)

		_, err = AssembleVariantObject(nil, nil, nil, nil)
		require.ErrorContains(t, err, "metadata dictionary is nil")

		_, err = AssembleVariantObject(dict, []byte{0x02, 0x01}, nil, nil)
		require.ErrorContains(t, err, "parse base VARIANT object")

		// Out-of-range field ID (5 >= dict len 1) in base object.
		badBase := EncodeVariantObject([]uint32{5}, [][]byte{EncodeVariantInt32(1)})
		_, err = AssembleVariantObject(dict, badBase, nil, nil)
		require.ErrorContains(t, err, "exceeds dictionary size")

		// Empty shredded field value.
		_, err = AssembleVariantObject(dict, nil, []VariantField{{Name: "a", Value: nil}}, nil)
		require.ErrorContains(t, err, "has empty VARIANT value")

		// Non-object base values (scalar and array) are rejected.
		for _, nonObj := range [][]byte{EncodeVariantInt32(7), EncodeVariantArray([][]byte{EncodeVariantInt32(1)})} {
			_, err = AssembleVariantObject(dict, nonObj, []VariantField{{Name: "a", Value: EncodeVariantInt32(1)}}, nil)
			require.ErrorContains(t, err, "base VARIANT value is not an object")
		}

		// Duplicate shredded field names are rejected.
		_, err = AssembleVariantObject(dict, nil, []VariantField{
			{Name: "a", Value: EncodeVariantInt32(1)},
			{Name: "a", Value: EncodeVariantInt32(2)},
		}, nil)
		require.ErrorContains(t, err, `duplicate object field "a"`)

		// Distinct base field IDs resolving to the same dictionary string are rejected when unshadowed.
		dupMeta := EncodeVariantMetadata([]string{"x", "x"})
		dupDict, err := ParseVariantMetadata(dupMeta)
		require.NoError(t, err)
		dupBase := EncodeVariantObject([]uint32{0, 1}, [][]byte{EncodeVariantInt32(1), EncodeVariantInt32(2)})
		_, err = AssembleVariantObject(dupDict, dupBase, nil, nil)
		require.ErrorContains(t, err, `duplicate object field "x"`)

		// Shredded field missing from dictionary.
		_, err = AssembleVariantObject(dict, nil, []VariantField{{Name: "missing", Value: EncodeVariantNull()}}, nil)
		require.ErrorContains(t, err, "not found in metadata dictionary")
	})
}
