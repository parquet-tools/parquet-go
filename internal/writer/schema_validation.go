package writer

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// validateSchemaForWrite rejects columns no value can be written into.
func (pw *ParquetWriter) validateSchemaForWrite() error {
	if pw.SchemaHandler == nil {
		return nil
	}
	if err := schema.ValidatePhysicalTypes(pw.SchemaHandler.SchemaElements); err != nil {
		return err
	}
	if err := pw.SchemaHandler.ValidateUniqueNames(); err != nil {
		return err
	}
	if err := pw.validateValueEncodings(); err != nil {
		return err
	}
	if err := pw.SchemaHandler.ValidateEncodingsForDataPageVersion(pw.dataPageVersion); err != nil {
		return fmt.Errorf("encoding validation: %w", err)
	}
	if idx, err := schema.ValidateElements(pw.SchemaHandler); err != nil {
		return fmt.Errorf("column [%s]: %w", pw.columnPath(int(idx)), err)
	}
	if err := pw.validateVariantsForWrite(); err != nil {
		return err
	}
	return nil
}

// validateVariantsForWrite rejects shredded or incomplete VARIANT groups that writers cannot emit.
func (pw *ParquetWriter) validateVariantsForWrite() error {
	for idx, se := range pw.SchemaHandler.SchemaElements {
		if se == nil || se.LogicalType == nil || se.LogicalType.VARIANT == nil {
			continue
		}
		info := schema.VariantInfo(pw.SchemaHandler, int32(idx))
		if info == nil {
			return fmt.Errorf("column [%s]: VARIANT write requires REQUIRED BYTE_ARRAY metadata and value children", pw.columnPath(idx))
		}
		if info.IsShredded || info.ValueIdx < 0 {
			return fmt.Errorf("column [%s]: writing shredded VARIANT or OPTIONAL value is not supported; use REQUIRED metadata and value", pw.columnPath(idx))
		}
	}
	return nil
}

// columnPath names a schema element for an error message, preferring its full path.
func (pw *ParquetWriter) columnPath(idx int) string {
	if schema.ColumnPath(pw.SchemaHandler, int32(idx)) != nil {
		return schema.Display(pw.SchemaHandler, int32(idx))
	}
	return pw.SchemaHandler.SchemaElements[idx].Name
}

// validateValueEncodings rejects value encodings that Arrow, DuckDB and other readers cannot decode.
func (pw *ParquetWriter) validateValueEncodings() error {
	// Readers still accept these tags so files written before this check stay readable.
	for idx, se := range pw.SchemaHandler.SchemaElements {
		if se == nil || se.Type == nil || idx >= len(schema.Infos(pw.SchemaHandler)) {
			continue
		}
		info := schema.Infos(pw.SchemaHandler)[idx]
		if info == nil {
			continue
		}
		switch info.Encoding {
		case format.Encoding_BIT_PACKED:
			// The spec allows it only for V1 levels; the page writer would stamp it on PLAIN values.
			return fmt.Errorf("column [%s]: BIT_PACKED encoding is not supported for writes; use PLAIN, or RLE for BOOLEAN", pw.columnPath(idx))
		case format.Encoding_PLAIN_DICTIONARY, format.Encoding_RLE_DICTIONARY:
			if *se.Type == format.Type_BOOLEAN {
				return fmt.Errorf("column [%s]: dictionary encoding is not supported for BOOLEAN", pw.columnPath(idx))
			}
		}
	}
	return nil
}

func canHoldOptionalNull(t reflect.Type, colType string) bool {
	return t.Kind() == reflect.Pointer || (t.Kind() == reflect.Interface && colType == "VARIANT")
}

func validateOptionalElement(t reflect.Type, tag *schema.Tag, fieldPath []string) error {
	if tag.Type == "VARIANT" ||
		tag.RepetitionType == format.FieldRepetitionType_REPEATED ||
		tag.Value.RepetitionType != format.FieldRepetitionType_OPTIONAL {
		return nil
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	var elemPath []string
	switch t.Kind() {
	case reflect.Slice:
		// A byte-backed physical type takes []byte as one scalar leaf, not a LIST.
		if tag.Type == "BYTE_ARRAY" || tag.Type == "FIXED_LEN_BYTE_ARRAY" || tag.Type == "INT96" {
			return nil
		}
		elemPath = append(fieldPath[:len(fieldPath):len(fieldPath)], "list", "element")
	case reflect.Map:
		elemPath = append(fieldPath[:len(fieldPath):len(fieldPath)], "key_value", "value")
	default:
		return nil
	}
	if elem := t.Elem(); !canHoldOptionalNull(elem, tag.Value.Type) {
		return fmt.Errorf("field [%s]: OPTIONAL requires a pointer, got %s",
			columnpath.Format(elemPath), elem)
	}
	return nil
}

// validateOptionalFields rejects OPTIONAL struct fields that cannot hold a null.
func validateOptionalFields(t reflect.Type, path []string) error {
	// Marshal writes an OPTIONAL field as null only for a nil pointer, or a nil VARIANT interface,
	// so any other field could never hold a null; readers need no check.
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array, reflect.Map:
		return validateOptionalFields(t.Elem(), path)
	case reflect.Struct:
	default:
		return nil
	}
	for _, f := range schema.TaggedStructFields(t) {
		tagStr := f.Tag.Get("parquet")
		tag, err := schema.StringToTag(tagStr)
		if err != nil {
			return fmt.Errorf("parse tag for field %s: %w", f.Name, err)
		}
		fieldPath := append(path[:len(path):len(path)], tag.ExName)
		if tag.RepetitionType == format.FieldRepetitionType_OPTIONAL && !canHoldOptionalNull(f.Type, tag.Type) {
			return fmt.Errorf("field [%s]: OPTIONAL requires a pointer, got %s",
				columnpath.Format(fieldPath), f.Type)
		}
		if err := validateOptionalElement(f.Type, tag, fieldPath); err != nil {
			return err
		}
		// VARIANT fields are encoded whole, never expanded from their Go type.
		if tag.Type == "VARIANT" || tag.Value.Type == "VARIANT" {
			continue
		}
		if err := validateOptionalFields(f.Type, fieldPath); err != nil {
			return err
		}
	}
	return nil
}
