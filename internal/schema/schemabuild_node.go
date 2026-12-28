package schema

import (
	"fmt"
	"reflect"
	"slices"

	"github.com/parquet-tools/parquet-go/format"
)

func parseStructFieldTag(tag, fieldName string) (*Tag, error) {
	info, err := parseTag(tag, fieldName)
	if err != nil {
		return nil, fmt.Errorf("parse tag: %w", err)
	}
	if err := ValidateTagAnnotations(info); err != nil {
		return nil, fmt.Errorf("validate tag annotations: %w", err)
	}
	info.InName = fieldName
	return info, nil
}

// hasTaggedFields reports whether t is a struct with direct parquet-tagged fields.
func hasTaggedFields(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	for i := range t.NumField() {
		if t.Field(i).Tag.Get("parquet") != "" {
			return true
		}
	}
	return false
}

// Create schema handler from a object
func createVariantSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	// REPEATED VARIANT keeps the slice in item.GoType; unwrap its element and pointer chains
	// (stopping on self-referential pointers, which VARIANT allows) so **int and **taggedStruct are checked.
	t := item.GoType
	if item.Info.RepetitionType == format.FieldRepetitionType_REPEATED && t.Kind() == reflect.Slice {
		if t.Elem().Kind() == reflect.Uint8 {
			return fmt.Errorf("field [%s]: []byte is one value, but a REPEATED field takes a slice of values", item.Info.InName)
		}
		t = t.Elem()
	}
	for seen := map[reflect.Type]bool{}; t.Kind() == reflect.Pointer && !seen[t]; t = t.Elem() {
		seen[t] = true
	}
	if err := ValidateIntegerKind(t.Kind()); err != nil {
		return err
	}
	if hasTaggedFields(t) {
		return fmt.Errorf("VARIANT field %s cannot use struct %v with parquet-tagged fields; use any or parquet.Variant", item.Info.InName, t)
	}
	// VARIANT is a GROUP with two required BYTE_ARRAY children: Metadata and Value
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt := item.Info.RepetitionType
	schema.RepetitionType = &rt

	// Get the LogicalType from the Tag (handles specification_version)
	// Always ensure VARIANT LogicalType is set
	logicalType, err := GetLogicalTypeFromTag(item.Info)
	if err != nil {
		return fmt.Errorf("get logicaltype from tag: %w", err)
	}
	if logicalType == nil || logicalType.VARIANT == nil {
		logicalType = format.NewLogicalType()
		logicalType.VARIANT = format.NewVariantType()
	}
	schema.LogicalType = logicalType
	var numChildren int32 = 2
	schema.NumChildren = &numChildren
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	// Add Value child (required binary)
	valueItem := NewItem()
	valueItem.Info = &Tag{InName: "Value", ExName: "value"}
	valueItem.Info.Type = "BYTE_ARRAY"
	valueItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	valueItem.Info.Encoding = item.Info.Encoding
	valueItem.Info.CompressionCodec = item.Info.CompressionCodec
	valueItem.Info.CompressionLevel = item.Info.CompressionLevel
	valueItem.GoType = reflect.TypeFor[[]byte]()
	*stack = append(*stack, valueItem)

	// Add Metadata child (required binary)
	metadataItem := NewItem()
	metadataItem.Info = &Tag{InName: "Metadata", ExName: "metadata"}
	metadataItem.Info.Type = "BYTE_ARRAY"
	metadataItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	metadataItem.Info.Encoding = item.Info.Encoding
	metadataItem.Info.CompressionCodec = item.Info.CompressionCodec
	metadataItem.Info.CompressionLevel = item.Info.CompressionLevel
	metadataItem.GoType = reflect.TypeFor[[]byte]()
	*stack = append(*stack, metadataItem)
	return nil
}

// TaggedStructFields returns the parquet-tagged fields of struct t, including exported fields promoted from untagged embedded structs.
func TaggedStructFields(t reflect.Type) []reflect.StructField {
	if t.Kind() != reflect.Struct {
		return nil
	}
	var out []reflect.StructField
	collectTaggedStructFields(t, t, nil, nil, &out)
	return out
}

func collectTaggedStructFields(root, cur reflect.Type, index []int, ancestors []reflect.Type, out *[]reflect.StructField) {
	ancestors = append(ancestors, cur)
	for i := range cur.NumField() {
		f := cur.Field(i)
		fieldIndex := append(index[:len(index):len(index)], i)
		if tagStr := f.Tag.Get("parquet"); tagStr != "" {
			// Promoted fields follow Go's visibility and shadowing rules, matching FieldByName.
			if len(fieldIndex) > 1 {
				if !f.IsExported() {
					continue
				}
				tf, ok := root.FieldByName(f.Name)
				if !ok || !slices.Equal(tf.Index, fieldIndex) {
					continue
				}
				f = tf
			}
			*out = append(*out, f)
			continue
		}
		if !f.Anonymous {
			continue
		}
		emb := f.Type
		if emb.Kind() == reflect.Pointer {
			emb = emb.Elem()
		}
		if emb.Kind() != reflect.Struct || slices.Contains(ancestors, emb) {
			continue
		}
		collectTaggedStructFields(root, emb, fieldIndex, ancestors, out)
	}
}

func (b builder) createStructSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	var fields []*Item
	for _, f := range TaggedStructFields(item.GoType) {
		newItem, err := fieldItem(f, f.Tag.Get("parquet"))
		if err != nil {
			return err
		}
		fields = append(fields, newItem)
	}
	// The group keeps the LIST or MAP annotation its tag names, as a JSON group does.
	schema, err := b.group(item.Info, int32(len(fields)))
	if err != nil {
		return err
	}
	*schemaElements = append(*schemaElements, schema)

	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)
	// The stack pops from the end, so the fields go on it last first.
	slices.Reverse(fields)
	*stack = append(*stack, fields...)
	return nil
}

// fieldItem is the schema item of a tagged struct field, which a pointer makes OPTIONAL.
func fieldItem(f reflect.StructField, tagStr string) (*Item, error) {
	info, err := parseStructFieldTag(tagStr, f.Name)
	if err != nil {
		return nil, fmt.Errorf("parse tag for field %s: %w", f.Name, err)
	}
	item := &Item{GoType: f.Type, Info: info}
	switch {
	case info.RepetitionType == format.FieldRepetitionType_REPEATED && f.Type.Kind() != reflect.Slice:
		// Not even a pointer to one: a REPEATED field is never null, it has no elements instead.
		return nil, fmt.Errorf("field [%s]: a REPEATED field takes a slice, not %v", info.InName, f.Type)
	case f.Type.Kind() == reflect.Pointer:
		if info.repetitionTypeSet && info.RepetitionType == format.FieldRepetitionType_REQUIRED {
			return nil, fmt.Errorf("field [%s]: a REQUIRED field cannot be a pointer, got %v", info.InName, f.Type)
		}
		item.GoType = f.Type.Elem()
		item.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
	}
	return item, nil
}

func createListSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	elemType := item.GoType.Elem()
	if item.Info.Value.repetitionTypeSet {
		switch item.Info.Value.RepetitionType {
		case format.FieldRepetitionType_REPEATED:
			return fmt.Errorf("field [%s]: a LIST element cannot be REPEATED", item.Info.InName)
		case format.FieldRepetitionType_REQUIRED:
			if elemType.Kind() == reflect.Pointer {
				return fmt.Errorf("field [%s]: a REQUIRED LIST element cannot be a pointer, got %v", item.Info.InName, elemType)
			}
		}
	}
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt1 := item.Info.RepetitionType
	schema.RepetitionType = &rt1
	var numField int32 = 1
	schema.NumChildren = &numField
	schema.LogicalType = &format.LogicalType{LIST: format.NewListType()}
	ct1 := format.ConvertedType_LIST
	schema.ConvertedType = &ct1
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	schema = format.NewSchemaElement()
	schema.Name = "List"
	rt2 := format.FieldRepetitionType_REPEATED
	schema.RepetitionType = &rt2
	schema.NumChildren = &numField
	*schemaElements = append(*schemaElements, schema)
	newInfo = &Tag{}
	DeepCopy(item.Info, newInfo)
	newInfo.InName, newInfo.ExName = "List", "list"
	*infos = append(*infos, newInfo)

	newItem := NewItem()
	newItem.Info = GetValueTagMap(item.Info)
	newItem.Info.InName = "Element"
	newItem.Info.ExName = "element"
	newItem.GoType = elemType
	if newItem.GoType.Kind() == reflect.Pointer {
		newItem.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
		newItem.GoType = elemType.Elem()
	} else if !newItem.Info.repetitionTypeSet {
		newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	}
	*stack = append(*stack, newItem)
	return nil
}

func createMapSchema(item *Item, stack *[]*Item, schemaElements *[]*format.SchemaElement, infos *[]*Tag) error {
	if item.Info.Key.repetitionTypeSet && item.Info.Key.RepetitionType != format.FieldRepetitionType_REQUIRED {
		return fmt.Errorf("field [%s]: a MAP key must be REQUIRED, got %v", item.Info.InName, item.Info.Key.RepetitionType)
	}
	valType := item.GoType.Elem()
	if item.Info.Value.repetitionTypeSet {
		switch item.Info.Value.RepetitionType {
		case format.FieldRepetitionType_REPEATED:
			return fmt.Errorf("field [%s]: a MAP value cannot be REPEATED", item.Info.InName)
		case format.FieldRepetitionType_REQUIRED:
			if valType.Kind() == reflect.Pointer {
				return fmt.Errorf("field [%s]: a REQUIRED MAP value cannot be a pointer, got %v", item.Info.InName, valType)
			}
		}
	}
	schema := format.NewSchemaElement()
	schema.Name = item.Info.InName
	rt1 := item.Info.RepetitionType
	schema.RepetitionType = &rt1
	var numField1 int32 = 1
	schema.NumChildren = &numField1
	schema.LogicalType = &format.LogicalType{MAP: format.NewMapType()}
	ct1 := format.ConvertedType_MAP
	schema.ConvertedType = &ct1
	*schemaElements = append(*schemaElements, schema)
	newInfo := &Tag{}
	DeepCopy(item.Info, newInfo)
	*infos = append(*infos, newInfo)

	schema = format.NewSchemaElement()
	schema.Name = "Key_value"
	rt2 := format.FieldRepetitionType_REPEATED
	schema.RepetitionType = &rt2
	var numField2 int32 = 2
	schema.NumChildren = &numField2
	ct2 := format.ConvertedType_MAP_KEY_VALUE
	schema.ConvertedType = &ct2
	*schemaElements = append(*schemaElements, schema)
	newInfo = &Tag{}
	DeepCopy(item.Info, newInfo)
	newInfo.InName, newInfo.ExName = "Key_value", "key_value"
	*infos = append(*infos, newInfo)

	newItem := NewItem()
	newItem.Info = GetValueTagMap(item.Info)
	newItem.GoType = valType
	if newItem.GoType.Kind() == reflect.Pointer {
		newItem.Info.RepetitionType = format.FieldRepetitionType_OPTIONAL
		newItem.GoType = valType.Elem()
	} else if !newItem.Info.repetitionTypeSet {
		newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	}
	*stack = append(*stack, newItem)

	newItem = NewItem()
	newItem.Info = GetKeyTagMap(item.Info)
	newItem.GoType = item.GoType.Key()
	newItem.Info.RepetitionType = format.FieldRepetitionType_REQUIRED
	*stack = append(*stack, newItem)
	return nil
}
