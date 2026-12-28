package marshal

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/types"
)

func TestVariantPlan_PartialProjectionAndValidation(t *testing.T) {
	req := format.FieldRepetitionType_REQUIRED
	opt := format.FieldRepetitionType_OPTIONAL
	rep := format.FieldRepetitionType_REPEATED
	ba := format.Type_BYTE_ARRAY
	i32 := format.Type_INT32
	vlt := &format.LogicalType{VARIANT: format.NewVariantType()}
	listLT := &format.LogicalType{LIST: format.NewListType()}
	meta := types.EncodeVariantMetadata(nil)

	t.Run("partial_column_projection_skips_missing_leaves", func(t *testing.T) {
		sh := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(3)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "value", RepetitionType: &opt, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		tables, _, _ := leafTables(t, sh, map[string]*layout.Table{
			"v.metadata": column([]any{meta}, []int32{0}, []int32{0}),
			"v.value":    column([]any{types.EncodeVariantString("raw")}, []int32{0}, []int32{1}),
		})
		var rows []struct{ V any }
		require.NoError(t, Unmarshal(tables, 0, 1, &rows, sh))
		require.Equal(t, "raw", rows[0].V)

		objSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: &i32},
		)
		objTables, _, _ := leafTables(t, objSH, map[string]*layout.Table{
			"v.metadata": column([]any{meta}, []int32{0}, []int32{0}),
		})
		var objRows []struct{ V any }
		require.NoError(t, Unmarshal(objTables, 0, 1, &objRows, objSH))
		require.Nil(t, objRows[0].V)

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
			"v.metadata": column([]any{meta}, []int32{0}, []int32{0}),
		})
		var arrRows []struct{ V any }
		require.NoError(t, Unmarshal(arrTables, 0, 1, &arrRows, arrSH))
		require.Nil(t, arrRows[0].V)

		badListSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "not_repeated", RepetitionType: &opt, Type: &i32},
		)
		badListTables, _, _ := leafTables(t, badListSH, map[string]*layout.Table{
			"v.metadata": column([]any{meta}, []int32{0}, []int32{0}),
		})
		var badListRows []struct{ V any }
		require.NoError(t, Unmarshal(badListTables, 0, 1, &badListRows, badListSH))
		require.Nil(t, badListRows[0].V)
	})

	t.Run("invalid_nested_shredded_types_rejected", func(t *testing.T) {
		badObjSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "a", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: common.ToPtr(format.Type_INT96)},
		)
		badObjTables, _, _ := leafTables(t, badObjSH, map[string]*layout.Table{
			"v.metadata":                  column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.a.typed_value": column([]any{nil}, []int32{0}, []int32{0}),
		})
		var rows []struct{ V any }
		require.ErrorContains(t, Unmarshal(badObjTables, 0, 1, &rows, badObjSH), "INT96 is not a type")

		badArrSH := variantTestSchema(t,
			&format.SchemaElement{Name: common.ParGoRootInName, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "v", RepetitionType: &req, NumChildren: common.ToPtr(int32(2)), LogicalType: vlt},
			&format.SchemaElement{Name: "metadata", RepetitionType: &req, Type: &ba},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, NumChildren: common.ToPtr(int32(1)), LogicalType: listLT},
			&format.SchemaElement{Name: "list", RepetitionType: &rep, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "element", RepetitionType: &req, NumChildren: common.ToPtr(int32(1))},
			&format.SchemaElement{Name: "typed_value", RepetitionType: &opt, Type: common.ToPtr(format.Type_INT96)},
		)
		badArrTables, _, _ := leafTables(t, badArrSH, map[string]*layout.Table{
			"v.metadata":                             column([]any{meta}, []int32{0}, []int32{0}),
			"v.typed_value.list.element.typed_value": column([]any{nil}, []int32{0}, []int32{0}),
		})
		require.ErrorContains(t, Unmarshal(badArrTables, 0, 1, &rows, badArrSH), "INT96 is not a type")

		require.Nil(t, leafTable(nil, -1))
	})
}
