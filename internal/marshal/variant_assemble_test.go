package marshal

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

// elementAt returns the index of the element at a dotted file path of sh.
func elementAt(t testing.TB, sh *schema.SchemaHandler, path string) int32 {
	t.Helper()
	var names []string
	if path != "" {
		names = strings.Split(path, ".")
	}
	index, err := schema.Lookup(sh, names)
	require.NoError(t, err, path)
	return index
}

// leafTables places tables, keyed by dotted file path, at their leaf ordinals of sh and bounds each to all its values.
func leafTables(t testing.TB, sh *schema.SchemaHandler, byPath map[string]*layout.Table) ([]*layout.Table, leafBounds, leafBounds) {
	t.Helper()
	tables := make([]*layout.Table, len(schema.Leaves(sh)))
	begins, ends := leafBounds{}, leafBounds{}
	for path, table := range byPath {
		index := elementAt(t, sh, path)
		leaf := schema.LeafOrdinal(sh, index)
		require.GreaterOrEqual(t, leaf, 0, "%s is not a leaf", path)
		table.Path = schema.ColumnPath(sh, index)
		tables[leaf] = table
		begins[leaf], ends[leaf] = 0, len(table.Values)
	}
	return tables, begins, ends
}

// column returns a table of values at the given levels.
func column(values []any, rls, dls []int32) *layout.Table {
	return &layout.Table{Values: values, RepetitionLevels: rls, DefinitionLevels: dls}
}

func variantTestSchema(t testing.TB, elements ...*format.SchemaElement) *schema.SchemaHandler {
	t.Helper()
	sh, err := schema.NewSchemaHandlerFromSchemaList(elements)
	require.NoError(t, err)
	return sh
}

func TestVariantAssembler_ObjectFieldsNamedLikeVariantColumns(t *testing.T) {
	// Object fields literally named "value", "metadata", and "typed_value" must assemble as object fields.
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}

	fieldGroup := func(name string) []*format.SchemaElement {
		return []*format.SchemaElement{
			{Name: name, RepetitionType: &req, NumChildren: common.ToPtr(int32(2))},
			{Name: "value", RepetitionType: &opt, Type: &ba},
			{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		}
	}
	elems := []*format.SchemaElement{
		{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
		{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
		{Name: "metadata", RepetitionType: &req, Type: &ba},
		{Name: "value", RepetitionType: &opt, Type: &ba},
		{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(3))},
	}
	elems = append(elems, fieldGroup("metadata")...)
	elems = append(elems, fieldGroup("value")...)
	elems = append(elems, fieldGroup("typed_value")...)

	sh := variantTestSchema(t, elems...)
	meta := types.EncodeVariantMetadata([]string{"extra", "metadata", "typed_value", "value"})
	base := types.EncodeVariantObject([]uint32{0}, [][]byte{types.EncodeVariantString("kept")})

	tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
		"v.metadata":                            column([]any{meta, meta}, []int32{0, 0}, []int32{0, 0}),
		"v.value":                               column([]any{base, nil}, []int32{0, 0}, []int32{1, 0}),
		"v.typed_value.metadata.value":          column([]any{nil, types.EncodeVariantNull()}, []int32{0, 0}, []int32{1, 2}),
		"v.typed_value.metadata.typed_value":    column([]any{int32(1), nil}, []int32{0, 0}, []int32{2, 1}),
		"v.typed_value.value.value":             column([]any{types.EncodeVariantString("s"), nil}, []int32{0, 0}, []int32{2, 1}),
		"v.typed_value.value.typed_value":       column([]any{nil, nil}, []int32{0, 0}, []int32{1, 1}),
		"v.typed_value.typed_value.value":       column([]any{nil, nil}, []int32{0, 0}, []int32{1, 1}),
		"v.typed_value.typed_value.typed_value": column([]any{int32(3), int32(4)}, []int32{0, 0}, []int32{2, 2}),
	})

	var rows []struct{ V any }
	require.NoError(t, Unmarshal(tables, 0, 2, &rows, sh))
	require.Equal(t, []struct{ V any }{
		{V: map[string]any{"extra": "kept", "metadata": int32(1), "value": "s", "typed_value": int32(3)}},
		{V: map[string]any{"metadata": nil, "typed_value": int32(4)}},
	}, rows)
}

func TestVariantAssembler_RequiredVsObjectMissing(t *testing.T) {
	// Both value and typed_value absent in a required position produces encoded VARIANT null;
	// the same state in an object field omits the field.
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}

	t.Run("required_root_produces_encoded_null", func(t *testing.T) {
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		meta := types.EncodeVariantMetadata(nil)
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata":    column([]any{meta}, []int32{0}, []int32{0}),
			"v.value":       column([]any{nil}, []int32{0}, []int32{0}),
			"v.typed_value": column([]any{nil}, []int32{0}, []int32{0}),
		})
		var rows []struct{ V types.Variant }
		require.NoError(t, Unmarshal(tables, 0, 1, &rows, sh))
		require.Equal(t, types.Variant{Metadata: meta, Value: types.EncodeVariantNull()}, rows[0].V)
	})

	t.Run("object_field_omitted_while_required_array_element_null", func(t *testing.T) {
		listLT := &format.LogicalType{LIST: format.NewListType()}
		rep := format.FieldRepetitionType_REPEATED
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "list", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "element", RepetitionType: &req, NumChildren: common.ToPtr(int32(2))},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		meta := types.EncodeVariantMetadata(nil)
		// Row 0 has two elements: first has neither value nor typed_value (becomes VARIANT null), second is 7.
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata":                             column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.value":       column([]any{nil, nil}, []int32{0, 1}, []int32{2, 2}),
			"v.typed_value.list.element.typed_value": column([]any{nil, int32(7)}, []int32{0, 1}, []int32{2, 3}),
		})
		var rows []struct{ V any }
		require.NoError(t, Unmarshal(tables, 0, 1, &rows, sh))
		require.Equal(t, []any{nil, int32(7)}, rows[0].V)
	})

	t.Run("zero_length_present_value_normalized_to_null", func(t *testing.T) {
		listLT := &format.LogicalType{LIST: format.NewListType()}
		rep := format.FieldRepetitionType_REPEATED
		meta := types.EncodeVariantMetadata([]string{"a"})

		// Inside a shredded array, a present empty value must become 0x00 so element offsets stay valid.
		arrSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "list", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "element", RepetitionType: &req, NumChildren: common.ToPtr(int32(2))},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		arrTables, _, _ := leafTables(t, arrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.value":       column([]any{[]byte{}, nil}, []int32{0, 1}, []int32{3, 2}),
			"v.typed_value.list.element.typed_value": column([]any{nil, int32(9)}, []int32{0, 1}, []int32{2, 3}),
		})
		var arrRows []struct{ V any }
		require.NoError(t, Unmarshal(arrTables, 0, 1, &arrRows, arrSH))
		require.Equal(t, []any{nil, int32(9)}, arrRows[0].V)

		// Inside a shredded object field, a present empty value must become 0x00 rather than failing assembly.
		objSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(2))},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		// Also exercise a present zero-length base value beside a shredded object (treated as absent base).
		objTables, _, _ := leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{meta}, []int32{0}, []int32{0}),
			"v.value":                     column([]any{[]byte{}}, []int32{0}, []int32{1}),
			"v.typed_value.a.value":       column([]any{[]byte{}}, []int32{0}, []int32{2}),
			"v.typed_value.a.typed_value": column([]any{nil}, []int32{0}, []int32{1}),
		})
		var objRows []struct{ V any }
		require.NoError(t, Unmarshal(objTables, 0, 1, &objRows, objSH))
		require.Equal(t, map[string]any{"a": nil}, objRows[0].V)
	})

	t.Run("fallback_metadata_is_not_shared_across_rows", func(t *testing.T) {
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "value", RepetitionType: &req, Type: &ba},
		)
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata": column([]any{nil, nil}, []int32{0, 0}, []int32{0, 0}),
			"v.value":    column([]any{types.EncodeVariantInt32(1), types.EncodeVariantInt32(2)}, []int32{0, 0}, []int32{0, 0}),
		})
		var rows []struct{ V types.Variant }
		require.NoError(t, Unmarshal(tables, 0, 2, &rows, sh))
		rows[0].V.Metadata[0] = 0xff
		require.Equal(t, []byte{0x01, 0x00, 0x00}, rows[1].V.Metadata)
	})

	t.Run("empty_shredded_object_and_empty_shredded_array", func(t *testing.T) {
		listLT := &format.LogicalType{LIST: format.NewListType()}
		rep := format.FieldRepetitionType_REPEATED
		meta := types.EncodeVariantMetadata([]string{"a"})

		objSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		objTables, _, _ := leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.a.typed_value": column([]any{nil}, []int32{0}, []int32{1}),
		})
		var objRows []struct{ V any }
		require.NoError(t, Unmarshal(objTables, 0, 1, &objRows, objSH))
		require.Equal(t, map[string]any{}, objRows[0].V)

		arrSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "list", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "element", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		arrTables, _, _ := leafTables(t, arrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.typed_value": column([]any{nil}, []int32{0}, []int32{1}),
		})
		var arrRows []struct{ V any }
		require.NoError(t, Unmarshal(arrTables, 0, 1, &arrRows, arrSH))
		require.Equal(t, []any{}, arrRows[0].V)
	})
}

func TestVariantAssembler_UnsortedDuplicateMetadataAndCache(t *testing.T) {
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}

	sh := variantTestSchema(t,
		&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
		&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
		&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
		&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
	)

	// Unsorted dictionary with duplicate "b" (IDs 0 and 2) and "a" (ID 1).
	meta1 := types.EncodeVariantMetadata([]string{"b", "a", "b"})
	meta2 := types.EncodeVariantMetadata([]string{"a", "z"})
	base1 := types.EncodeVariantObject([]uint32{2}, [][]byte{types.EncodeVariantInt32(20)})
	base2 := types.EncodeVariantObject([]uint32{1}, [][]byte{types.EncodeVariantInt32(99)})

	tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
		"v.metadata":                  column([]any{meta1, meta1, meta2}, []int32{0, 0, 0}, []int32{0, 0, 0}),
		"v.value":                     column([]any{base1, base1, base2}, []int32{0, 0, 0}, []int32{1, 1, 1}),
		"v.typed_value.a.typed_value": column([]any{int32(1), int32(2), int32(3)}, []int32{0, 0, 0}, []int32{2, 2, 2}),
	})

	var rows []struct{ V any }
	require.NoError(t, Unmarshal(tables, 0, 3, &rows, sh))
	require.Equal(t, []struct{ V any }{
		{V: map[string]any{"a": int32(1), "b": int32(20)}},
		{V: map[string]any{"a": int32(2), "b": int32(20)}},
		{V: map[string]any{"a": int32(3), "z": int32(99)}},
	}, rows)
}

func TestVariantAssembler_LegacyListAndEdgeCases(t *testing.T) {
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	rep := format.FieldRepetitionType_REPEATED
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}
	listLT := &format.LogicalType{LIST: format.NewListType()}

	t.Run("legacy_two_level_shredded_list", func(t *testing.T) {
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "array", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata":                      column([]any{nil}, []int32{0}, []int32{0}),
			"v.typed_value.array.typed_value": column([]any{int32(10), int32(20)}, []int32{0, 1}, []int32{3, 3}),
		})
		var rows []struct{ V any }
		require.NoError(t, Unmarshal(tables, 0, 1, &rows, sh))
		require.Equal(t, []any{int32(10), int32(20)}, rows[0].V)
	})

	t.Run("errors", func(t *testing.T) {
		// Invalid metadata type.
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata":    column([]any{123}, []int32{0}, []int32{0}),
			"v.typed_value": column([]any{int32(1)}, []int32{0}, []int32{1}),
		})
		var rows []struct{ V any }
		require.ErrorContains(t, Unmarshal(tables, 0, 1, &rows, sh), "unexpected metadata type")

		// Wrong Go physical type in typed_value leaf.
		emptyMeta := types.EncodeVariantMetadata(nil)
		tables, _, _ = leafTables(t, sh, map[string]*layout.Table{
			"v.metadata":    column([]any{emptyMeta}, []int32{0}, []int32{0}),
			"v.typed_value": column([]any{"wrong"}, []int32{0}, []int32{1}),
		})
		require.ErrorContains(t, Unmarshal(tables, 0, 1, &rows, sh), "not an INT32")

		// Invalid metadata bytes, field error, and non-object base inside shredded object.
		objSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		objTables, _, _ := leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{[]byte{0x02, 0x00, 0x00}}, []int32{0}, []int32{0}),
			"v.value":                     column([]any{nil}, []int32{0}, []int32{0}),
			"v.typed_value.a.typed_value": column([]any{int32(1)}, []int32{0}, []int32{2}),
		})
		require.ErrorContains(t, Unmarshal(objTables, 0, 1, &rows, objSH), "unsupported variant metadata version")

		objTables, _, _ = leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{types.EncodeVariantMetadata([]string{"a"})}, []int32{0}, []int32{0}),
			"v.value":                     column([]any{nil}, []int32{0}, []int32{0}),
			"v.typed_value.a.typed_value": column([]any{"bad"}, []int32{0}, []int32{2}),
		})
		require.ErrorContains(t, Unmarshal(objTables, 0, 1, &rows, objSH), "not an INT32")

		objTables, _, _ = leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{types.EncodeVariantMetadata([]string{"a"})}, []int32{0}, []int32{0}),
			"v.value":                     column([]any{types.EncodeVariantInt32(7)}, []int32{0}, []int32{1}),
			"v.typed_value.a.typed_value": column([]any{int32(1)}, []int32{0}, []int32{2}),
		})
		require.ErrorContains(t, Unmarshal(objTables, 0, 1, &rows, objSH), "base VARIANT value is not an object")

		// Array element misalignment and element error.
		arrSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "list", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "element", RepetitionType: &req, NumChildren: common.ToPtr(int32(2))},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		// Missing element in typed_value column inside array.
		arrTables, _, _ := leafTables(t, arrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{emptyMeta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.value":       column([]any{nil, nil}, []int32{0, 1}, []int32{2, 2}),
			"v.typed_value.list.element.typed_value": column([]any{int32(1)}, []int32{0}, []int32{3}),
		})
		require.ErrorContains(t, Unmarshal(arrTables, 0, 1, &rows, arrSH), "misaligned VARIANT child")

		// Extra element in typed_value column inside array.
		arrTables, _, _ = leafTables(t, arrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{emptyMeta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.value":       column([]any{nil}, []int32{0}, []int32{2}),
			"v.typed_value.list.element.typed_value": column([]any{int32(1), int32(2)}, []int32{0, 1}, []int32{3, 3}),
		})
		require.ErrorContains(t, Unmarshal(arrTables, 0, 1, &rows, arrSH), "misaligned VARIANT child")

		// Element encoding error inside array.
		arrTables, _, _ = leafTables(t, arrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{emptyMeta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.value":       column([]any{nil}, []int32{0}, []int32{2}),
			"v.typed_value.list.element.typed_value": column([]any{"bad"}, []int32{0}, []int32{3}),
		})
		require.ErrorContains(t, Unmarshal(arrTables, 0, 1, &rows, arrSH), "not an INT32")
	})
}

func BenchmarkUnmarshalShreddedVariant(b *testing.B) {
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	ba := format.Type_BYTE_ARRAY
	i64 := format.Type_INT64
	strLT := &format.LogicalType{STRING: format.NewStringType()}
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}

	sh := variantTestSchema(b,
		&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
		&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
		&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
		&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(2))},
		&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i64},
		&format.SchemaElement{Name: "b", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
		&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &ba, LogicalType: strLT},
	)

	meta := types.EncodeVariantMetadata([]string{"a", "b", "c"})
	base := types.EncodeVariantObject([]uint32{2}, [][]byte{types.EncodeVariantInt32(99)})

	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			metas := make([]any, n)
			bases := make([]any, n)
			as := make([]any, n)
			bs := make([]any, n)
			rls := make([]int32, n)
			dls0 := make([]int32, n)
			dls1 := make([]int32, n)
			dls2 := make([]int32, n)
			for i := range n {
				metas[i] = meta
				bases[i] = base
				as[i] = int64(i)
				bs[i] = "iceberg"
				dls1[i] = 1
				dls2[i] = 2
			}
			tables, _, _ := leafTables(b, sh, map[string]*layout.Table{
				"v.metadata":                  column(metas, rls, dls0),
				"v.value":                     column(bases, rls, dls1),
				"v.typed_value.a.typed_value": column(as, rls, dls2),
				"v.typed_value.b.typed_value": column(bs, rls, dls2),
			})
			type row struct {
				V types.Variant
			}
			b.ReportAllocs()
			for b.Loop() {
				rows := make([]row, 0, n)
				if err := Unmarshal(tables, 0, n, &rows, sh); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
