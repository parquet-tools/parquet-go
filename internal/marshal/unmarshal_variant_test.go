package marshal

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

func TestAssignVariantToTarget(t *testing.T) {
	nullVariant := types.Variant{Metadata: []byte{0x01, 0x00, 0x00}, Value: []byte{0x00}}
	strVariant := types.Variant{Metadata: []byte{0x01, 0x00, 0x00}, Value: types.EncodeVariantString("ok")}

	t.Run("direct_variant", func(t *testing.T) {
		var dst types.Variant
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), strVariant))
		require.Equal(t, strVariant, dst)
	})

	t.Run("pointer_variant_preserves_encoded_null", func(t *testing.T) {
		var dst *types.Variant
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), nullVariant))
		require.NotNil(t, dst)
		require.Equal(t, nullVariant, *dst)
	})

	t.Run("direct_interface_null_and_value", func(t *testing.T) {
		var dst any = "previous"
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), nullVariant))
		require.Nil(t, dst)
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), strVariant))
		require.Equal(t, "ok", dst)
	})

	t.Run("pointer_interface_preserves_present_null", func(t *testing.T) {
		var dst *any
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), nullVariant))
		require.NotNil(t, dst)
		require.Nil(t, *dst)

		// Corrupt variant falls back to storing the raw Variant in the interface.
		corrupt := types.Variant{Metadata: []byte{0xff}, Value: []byte{0xff}}
		require.NoError(t, assignVariantToTarget(reflect.ValueOf(&dst).Elem(), corrupt))
		require.Equal(t, corrupt, *dst)
	})

	t.Run("incompatible_target_errors", func(t *testing.T) {
		var s string
		require.ErrorContains(t, assignVariantToTarget(reflect.ValueOf(&s).Elem(), strVariant), "could not set variant value at path end")

		var errTarget error
		require.ErrorContains(t, assignVariantToTarget(reflect.ValueOf(&errTarget).Elem(), strVariant), "does not implement")
	})
}

func TestUnmarshal_ShreddedVariant_NoDuplicateRows(t *testing.T) {
	type VariantRow struct {
		ID      int32 `parquet:"name=id, type=INT32"`
		Variant any   `parquet:"name=variant, type=VARIANT"`
	}

	sh, err := schema.NewSchemaHandlerFromStruct(new(VariantRow))
	require.NoError(t, err)

	numRows := 10
	idValues := make([]any, numRows)
	metaBytes := []byte{0x01, 0x00, 0x00}
	metaValues := make([]any, numRows)
	valBytes := []byte{0x00}
	valValues := make([]any, numRows)

	rLs := make([]int32, numRows)
	dLs := make([]int32, numRows)
	for i := range numRows {
		idValues[i] = int32(i)
		metaValues[i] = metaBytes
		valValues[i] = valBytes
	}

	tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
		"id":               column(idValues, rLs, dLs),
		"variant.metadata": column(metaValues, rLs, dLs),
		"variant.value":    column(valValues, rLs, dLs),
	})

	dst := make([]VariantRow, 0)
	require.NoError(t, Unmarshal(tables, 0, numRows, &dst, sh))
	require.Len(t, dst, numRows)

	for i := range numRows {
		require.Equal(t, int32(i), dst[i].ID)
		require.Nil(t, dst[i].Variant)
	}
}

func TestUnmarshalNestedVariantGroupBatch(t *testing.T) {
	type inner struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type outer struct {
		Inner *inner `parquet:"name=inner"`
	}
	type row struct {
		Outer *outer `parquet:"name=outer"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	values := []any{row{Outer: &outer{Inner: &inner{V: "skip"}}}, row{}, row{Outer: &outer{}}, row{Outer: &outer{Inner: &inner{}}}}
	tables, err := encodeRows(values, sh)
	require.NoError(t, err)

	var got []row
	require.NoError(t, Unmarshal(tables, 1, 4, &got, sh))
	require.Equal(t, []row{{}, {Outer: &outer{}}, {Outer: &outer{Inner: &inner{}}}}, got)
}

func TestUnmarshalAbsentParentOfRequiredVariant(t *testing.T) {
	type group struct {
		V any `parquet:"name=v, type=VARIANT, repetitiontype=REQUIRED"`
	}
	type row struct {
		G *group `parquet:"name=g"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := encodeRows([]any{row{}}, sh)
	require.NoError(t, err)
	var got []row
	require.NoError(t, Unmarshal(tables, 0, 1, &got, sh))
	require.Equal(t, []row{{}}, got)
}

func TestUnmarshalRepeatedVariant(t *testing.T) {
	type item struct {
		I int32 `parquet:"name=i, type=INT32"`
		V any   `parquet:"name=v, type=VARIANT"`
	}
	type repeatedGroup struct {
		L []item `parquet:"name=l, repetitiontype=REPEATED"`
	}
	type listGroup struct {
		L []item `parquet:"name=l, type=LIST"`
	}
	type repeated struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type mapping struct {
		M map[string]any `parquet:"name=m, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=VARIANT"`
	}
	items := []item{{1, "a"}, {2, "b"}}
	values := []any{"a", "b"}
	for _, tc := range []struct {
		name string
		row  any
		next any
	}{
		{"repeated group", repeatedGroup{items}, repeatedGroup{[]item{{3, "c"}}}},
		{"list of groups", listGroup{items}, listGroup{[]item{{3, "c"}}}},
		{"repeated variant", repeated{values}, repeated{[]any{[]any{"c"}}}},
		{"list of variants", list{values}, list{[]any{"c"}}},
		{"map of variants", mapping{map[string]any{"one": "a", "two": "b"}}, mapping{map[string]any{"three": "c"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rowType := reflect.TypeOf(tc.row)
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(rowType).Interface())
			require.NoError(t, err)
			rows := []any{reflect.Zero(rowType).Interface(), tc.row, tc.next}
			tables, err := encodeRows(rows, sh)
			require.NoError(t, err)
			for _, bounds := range [][2]int{{0, 3}, {0, 1}, {1, 2}, {2, 3}} {
				dst := reflect.New(reflect.SliceOf(rowType))
				require.NoError(t, Unmarshal(tables, bounds[0], bounds[1], dst.Interface(), sh))
				result := dst.Elem()
				require.Equal(t, bounds[1]-bounds[0], result.Len())
				for i := range result.Len() {
					if i+bounds[0] == 0 {
						require.Empty(t, result.Index(i).Field(0).Interface())
					} else {
						require.Equal(t, rows[i+bounds[0]], result.Index(i).Interface())
					}
				}
			}
		})
	}
}

func TestUnmarshalOptionalVariantNullStates(t *testing.T) {
	type group struct {
		V *any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	type row struct {
		V *any   `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
		G *group `parquet:"name=g"`
	}
	var null any
	var value any = "x"
	rows := []row{{}, {G: &group{}}, {&null, &group{&value}}, {&value, &group{&null}}}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := encodeRows([]any{rows[0], rows[1], rows[2], rows[3]}, sh)
	require.NoError(t, err)

	var got []row
	require.NoError(t, Unmarshal(tables, 0, len(rows), &got, sh))
	require.Equal(t, rows, got)

	// Absent optional non-pointer types.Variant stays zero rather than becoming encoded null;
	// present encoded null populates the raw Variant bytes.
	type rawRow struct {
		V types.Variant
		G *struct{ V *types.Variant }
	}
	var rawGot []rawRow
	require.NoError(t, Unmarshal(tables, 0, len(rows), &rawGot, sh))
	require.Equal(t, types.Variant{}, rawGot[0].V)
	require.Nil(t, rawGot[0].G)
	require.Equal(t, types.Variant{}, rawGot[1].V)
	require.NotNil(t, rawGot[1].G)
	require.Nil(t, rawGot[1].G.V)
	require.Equal(t, types.Variant{Metadata: []byte{1, 0, 0}, Value: []byte{0}}, rawGot[2].V)
	require.NotNil(t, rawGot[3].G.V)
	require.Equal(t, types.Variant{Metadata: []byte{1, 0, 0}, Value: []byte{0}}, *rawGot[3].G.V)
}

func TestUnmarshalMissingVariantField(t *testing.T) {
	type row struct {
		V *any `parquet:"name=v, type=VARIANT, repetitiontype=OPTIONAL"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)

	// Present row reaches field lookup and reports the missing field.
	var val any = "x"
	tables, err := encodeRows([]any{row{V: &val}}, sh)
	require.NoError(t, err)
	var missing []struct{}
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &missing, sh), `field "V" not found`)
}

func TestUnmarshalVariantCollectionAlignment(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		levels []int32
		want   string
	}{
		{"missing value", []int32{0}, "misaligned"},
		{"extra value", []int32{0, 1, 1}, "misaligned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tables, err := encodeRows([]any{row{[]any{"a", "b"}}}, sh)
			require.NoError(t, err)
			table := tableAt(t, sh, tables, "v", "value")
			table.Values = make([]any, len(tc.levels))
			table.DefinitionLevels = make([]int32, len(tc.levels))
			table.RepetitionLevels = tc.levels
			var dst []row
			require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh), tc.want)
		})
	}
}

func TestUnmarshalVariantCollectionErrors(t *testing.T) {
	type row struct {
		V []any `parquet:"name=v, type=VARIANT, repetitiontype=REPEATED"`
	}
	sh, err := schema.NewSchemaHandlerFromStruct(new(row))
	require.NoError(t, err)
	tables, err := encodeRows([]any{row{[]any{"a"}}}, sh)
	require.NoError(t, err)
	var missingField []struct{}
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &missingField, sh), "field \"V\" not found")
	var dst []row
	tableAt(t, sh, tables, "v", "value").Values[0] = 42
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh), "unexpected value type")
	tables, err = encodeRows([]any{row{[]any{"a"}}}, sh)
	require.NoError(t, err)
	v := elementAt(t, sh, "v")
	info := schema.Infos(sh)[v]
	schema.Infos(sh)[v] = nil
	require.ErrorContains(t, Unmarshal(tables, 0, 1, &dst, sh), fmt.Sprintf("missing schema information at index %d", v))
	schema.Infos(sh)[v] = info
	// Without its metadata column the VARIANT reads as absent.
	tables[schema.LeafOrdinal(sh, elementAt(t, sh, "v.metadata"))] = nil
	require.NoError(t, Unmarshal(tables, 0, 1, &dst, sh))
}

// TestUnmarshalVariantIntoInterfaceWithMethods pins that a decoded value an interface cannot hold is an error, not a panic.
func TestUnmarshalVariantIntoInterfaceWithMethods(t *testing.T) {
	type plain struct {
		V any `parquet:"name=v, type=VARIANT"`
	}
	type list struct {
		L []any `parquet:"name=l, type=LIST, valuetype=VARIANT"`
	}
	type nested struct {
		Group plain `parquet:"name=group"`
	}
	for name, tc := range map[string]struct {
		row    any
		target any
		errMsg string
	}{
		"plain into an interface": {plain{"a"}, []struct{ V fmt.Stringer }{}, "does not implement"},
		"plain into a pointer":    {plain{"a"}, []struct{ V *fmt.Stringer }{}, "does not implement"},
		"list into interfaces":    {list{[]any{"a", "b"}}, []struct{ L []error }{}, "does not implement"},
		// The group's interface is reached with its VARIANT field still to go.
		"group into an interface": {nested{plain{"a"}}, []struct{ Group error }{}, "cannot convert"},
	} {
		t.Run(name, func(t *testing.T) {
			sh, err := schema.NewSchemaHandlerFromStruct(reflect.New(reflect.TypeOf(tc.row)).Interface())
			require.NoError(t, err)
			tables, err := encodeRows([]any{tc.row}, sh)
			require.NoError(t, err)
			dst := reflect.New(reflect.TypeOf(tc.target)).Interface()
			require.NotPanics(t, func() { err = Unmarshal(tables, 0, 1, dst, sh) })
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

// A typed_value type the spec does not list fails even when no row reaches the column.
func TestUnmarshalRefusedShreddedType(t *testing.T) {
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
		{Name: "v", RepetitionType: &opt, NumChildren: common.ToPtr(int32(2)), LogicalType: &format.LogicalType{VARIANT: format.NewVariantType()}},
		{Name: "metadata", RepetitionType: &req, Type: &ba},
		{Name: "typed_value", RepetitionType: &opt, Type: &i32, LogicalType: &format.LogicalType{INTEGER: &format.IntType{BitWidth: 32, IsSigned: false}}},
	})
	require.NoError(t, err)
	require.Equal(t, []int32{elementAt(t, sh, "v")}, schema.Variants(sh))

	tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
		"v.metadata":    column([]any{nil, nil}, []int32{0, 0}, []int32{0, 0}),
		"v.typed_value": column([]any{nil, nil}, []int32{0, 0}, []int32{0, 0}),
	})
	var rows []struct{ V *types.Variant }
	err = Unmarshal(tables, 0, 2, &rows, sh)
	require.ErrorContains(t, err, "typed_value column v.typed_value: INT32 IntType({BitWidth:32 IsSigned:false}) is not a type")
}

// The read schema drops a DECIMAL its physical type cannot hold, so the column is judged by that type alone.
func TestUnmarshalShreddedDecimalAnnotation(t *testing.T) {
	tests := map[string]struct {
		physical format.Type
		decimal  *format.DecimalType
		value    any
		want     any
		message  string
	}{
		"dropped_on_int32": {physical: format.Type_INT32, decimal: &format.DecimalType{Precision: 12, Scale: 2}, value: int32(1234), want: int32(1234)},
		"refused_on_bytes": {physical: format.Type_BYTE_ARRAY, decimal: &format.DecimalType{Precision: 40, Scale: 2}, value: "\x01", message: "BYTE_ARRAY DecimalType"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			metadata := format.Type_BYTE_ARRAY
			sh, err := schema.NewReadSchema([]*format.SchemaElement{
				{Name: "root", NumChildren: common.ToPtr(int32(1))},
				{Name: "v", NumChildren: common.ToPtr(int32(2)), RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL), LogicalType: &format.LogicalType{VARIANT: format.NewVariantType()}},
				{Name: "metadata", Type: &metadata, RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED)},
				{Name: "typed_value", Type: &tc.physical, RepetitionType: common.ToPtr(format.FieldRepetitionType_OPTIONAL), LogicalType: &format.LogicalType{DECIMAL: tc.decimal}},
			})
			require.NoError(t, err)
			columns := map[string]*layout.Table{}
			for leaf, value := range map[string]any{"metadata": string(types.EncodeVariantMetadata(nil)), "typed_value": tc.value} {
				index, err := sh.Lookup(columnpath.Path{"v", leaf})
				require.NoError(t, err)
				dl, err := sh.MaxDefinitionLevel(index)
				require.NoError(t, err)
				columns["v."+leaf] = column([]any{value}, []int32{0}, []int32{dl})
			}
			tables, _, _ := leafTables(t, sh, columns)
			var rows []struct{ V *types.Variant }
			err = Unmarshal(tables, 0, 1, &rows, sh)
			if tc.message != "" {
				require.ErrorContains(t, err, tc.message)
				return
			}
			require.NoError(t, err)
			got, err := types.ConvertVariantValue(*rows[0].V)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
