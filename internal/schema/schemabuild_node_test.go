package schema

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet/format"
	"github.com/parquet-tools/parquet/internal/common"
)

func TestCreateVariantSchema_StructBacked(t *testing.T) {
	t.Run("field_without_parquet_tag_is_skipped", func(t *testing.T) {
		// covers schemabuild.go line 75: skip fields with no parquet tag inside VARIANT struct
		type VariantWithExtra struct {
			Metadata []byte `parquet:"name=metadata, type=BYTE_ARRAY"`
			Value    []byte `parquet:"name=value, type=BYTE_ARRAY"`
			NoTag    string // no parquet tag — must be skipped
		}
		type Outer struct {
			V VariantWithExtra `parquet:"name=v, type=VARIANT"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(Outer))
		require.NoError(t, err)
		// root (0), V group (1), Metadata (2), Value (3) — NoTag must not appear
		require.Equal(t, 4, len(sh.SchemaElements))
	})

	t.Run("pointer_field_becomes_optional", func(t *testing.T) {
		// covers schemabuild.go line 88: pointer field in VARIANT struct → OPTIONAL repetition
		type VariantWithPtr struct {
			Metadata []byte  `parquet:"name=metadata, type=BYTE_ARRAY"`
			Value    *[]byte `parquet:"name=value, type=BYTE_ARRAY"`
		}
		type Outer struct {
			V VariantWithPtr `parquet:"name=v, type=VARIANT"`
		}
		sh, err := NewSchemaHandlerFromStruct(new(Outer))
		require.NoError(t, err)
		require.Equal(t, 4, len(sh.SchemaElements))
		// Value field (index 3) must be OPTIONAL because it's a pointer
		require.Equal(t, format.FieldRepetitionType_OPTIONAL, sh.Infos[3].RepetitionType)
	})

	t.Run("invalid_tag_in_variant_struct_returns_error", func(t *testing.T) {
		// covers schemabuild.go lines 83–85 and 264–266: parse error for a field
		// inside a struct-backed VARIANT propagates out of NewSchemaHandlerFromStruct.
		type VariantWithBadTag struct {
			Metadata []byte `parquet:"name=metadata, type=BYTE_ARRAY"`
			Bad      int32  `parquet:"name=bad, type=INT32, encoding=INVALID_ENCODING"`
		}
		type Outer struct {
			V VariantWithBadTag `parquet:"name=v, type=VARIANT"`
		}
		_, err := NewSchemaHandlerFromStruct(new(Outer))
		require.Error(t, err)
		require.Contains(t, err.Error(), "parse tag")
	})
}

func TestCreateStructSchemaAnnotation(t *testing.T) {
	type entry struct {
		K int32 `parquet:"name=k, type=INT32"`
	}
	type mapRow struct {
		M struct {
			Entries []entry `parquet:"name=entries, repetitiontype=REPEATED"`
		} `parquet:"name=m, convertedtype=MAP"`
	}
	type listRow struct {
		L struct {
			Bag []entry `parquet:"name=bag, repetitiontype=REPEATED"`
		} `parquet:"name=l, logicaltype=LIST"`
	}
	type textRow struct {
		S struct {
			X int32 `parquet:"name=x, type=INT32"`
		} `parquet:"name=s, convertedtype=UTF8"`
	}
	type bogusRow struct {
		S struct {
			X int32 `parquet:"name=x, type=INT32"`
		} `parquet:"name=s, convertedtype=BOGUS"`
	}
	tests := map[string]struct {
		obj       any
		converted *format.ConvertedType
		logical   func(*format.LogicalType) bool
		errMsg    string
		readErr   bool // the tag does not parse, so NewReadSchema fails before any annotation is dropped
	}{
		"map":       {obj: new(mapRow), converted: common.ToPtr(format.ConvertedType_MAP), logical: (*format.LogicalType).IsSetMAP},
		"list":      {obj: new(listRow), converted: common.ToPtr(format.ConvertedType_LIST), logical: (*format.LogicalType).IsSetLIST},
		"not_group": {obj: new(textRow), errMsg: "does not match group or primitive field"},
		"unknown":   {obj: new(bogusRow), errMsg: "convertedtype [BOGUS]", readErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sh, err := NewSchemaHandlerFromStruct(tt.obj)
			if tt.errMsg != "" {
				require.ErrorContains(t, err, tt.errMsg)
				read, err := NewReadSchema(tt.obj)
				if tt.readErr {
					require.Error(t, err)
					return
				}
				// A reader projection drops an annotation the group cannot carry.
				require.NoError(t, err)
				require.Nil(t, read.SchemaElements[1].ConvertedType)
				require.Nil(t, read.SchemaElements[1].LogicalType)
				return
			}
			require.NoError(t, err)
			group := sh.SchemaElements[1]
			require.Equal(t, tt.converted, group.ConvertedType)
			require.True(t, tt.logical(group.LogicalType))
			// The struct keeps its Go names; only the writer gives the levels the spec's names.
			require.Equal(t, int32(1), group.GetNumChildren())
			require.Equal(t, "K", sh.SchemaElements[3].GetName())
		})
	}
}

func TestTaggedStructFields_Embedded(t *testing.T) {
	type Base struct {
		ID   int32  `parquet:"name=id, type=INT32"`
		Name string `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	}
	type hidden struct {
		Secret int32 `parquet:"name=secret, type=INT32"`
		priv   int32 `parquet:"name=priv, type=INT32"` //nolint:unused // exercises skipping unexported promoted fields
	}
	type SameA struct {
		Dup int32 `parquet:"name=dup, type=INT32"`
	}
	type SameB struct {
		Dup int32 `parquet:"name=dup, type=INT32"`
	}
	type Tagged struct {
		Inner int32 `parquet:"name=inner, type=INT32"`
	}
	type Self struct {
		*Self
		X int32 `parquet:"name=x, type=INT32"`
	}
	type Row struct {
		Base
		*hidden
		SameA
		SameB
		Tagged `parquet:"name=tagged"`
		Name   int64 `parquet:"name=name, type=INT64"` // shadows Base.Name
	}

	sh, err := NewSchemaHandlerFromStruct(new(Row))
	require.NoError(t, err)
	var names []string
	for _, idx := range Children(sh, 0) {
		names = append(names, sh.Infos[idx].ExName)
	}
	require.Equal(t, []string{"id", "secret", "tagged", "name"}, names)
	// Shadowed Name keeps the outer INT64 type, and Tagged remains a nested group.
	nameIdx, err := Lookup(sh, []string{"name"})
	require.NoError(t, err)
	require.Equal(t, format.Type_INT64, sh.SchemaElements[nameIdx].GetType())
	innerIdx, err := Lookup(sh, []string{"tagged", "inner"})
	require.NoError(t, err)
	require.Equal(t, format.Type_INT32, sh.SchemaElements[innerIdx].GetType())

	// Returned StructFields carry Index paths rooted at the enclosing struct.
	rowType := reflect.TypeFor[Row]()
	fields := TaggedStructFields(rowType)
	require.Len(t, fields, 4)
	for _, f := range fields {
		tf, ok := rowType.FieldByName(f.Name)
		require.True(t, ok)
		require.Equal(t, tf.Index, f.Index)
	}
	require.Nil(t, TaggedStructFields(reflect.TypeFor[int32]()))

	// A self-embedded pointer stops recursing rather than looping.
	selfSH, err := NewSchemaHandlerFromStruct(new(Self))
	require.NoError(t, err)
	require.Len(t, Leaves(selfSH), 1)

	// A VARIANT struct only reads direct tagged fields; an untagged embedded struct stays part of the encoded value.
	type VariantBase struct {
		Metadata   []byte `parquet:"name=metadata, type=BYTE_ARRAY"`
		Value      []byte `parquet:"name=value, type=BYTE_ARRAY"`
		TypedValue *int32 `parquet:"name=typed_value, type=INT32"`
	}
	type EmbeddedVariant struct {
		VariantBase
	}
	type VariantRow struct {
		V EmbeddedVariant `parquet:"name=v, type=VARIANT"`
	}
	vsh, err := NewSchemaHandlerFromStruct(new(VariantRow))
	require.NoError(t, err)
	var vnames []string
	for _, idx := range Children(vsh, 1) {
		vnames = append(vnames, vsh.Infos[idx].ExName)
	}
	require.Equal(t, []string{"metadata", "value"}, vnames)
}
