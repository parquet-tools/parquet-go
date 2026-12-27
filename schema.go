package parquet

import (
	"github.com/parquet-tools/parquet/internal/columnpath"
	ischema "github.com/parquet-tools/parquet/internal/schema"
)

// ColumnPath names a column by its file field names below the schema root, such as ColumnPath{"address", "city"}.
type ColumnPath = columnpath.Path

// SchemaHandler holds a Parquet schema tree and finds its elements by [ColumnPath].
type SchemaHandler = ischema.SchemaHandler

// VariantSchemaInfo describes a VARIANT group column and its metadata/value/typed_value children.
type VariantSchemaInfo = ischema.VariantSchemaInfo

var (
	// StringToVariableName converts a schema field name to an exported Go identifier.
	StringToVariableName = ischema.StringToVariableName
	// NewSchemaHandlerFromJSON builds a SchemaHandler from a JSON schema document.
	NewSchemaHandlerFromJSON = ischema.NewSchemaHandlerFromJSON
	// NewSchemaHandlerFromStruct builds a SchemaHandler from a Go struct type or pointer.
	NewSchemaHandlerFromStruct = ischema.NewSchemaHandlerFromStruct
	// NewSchemaHandlerFromSchemaList builds a SchemaHandler from raw Thrift schema elements.
	NewSchemaHandlerFromSchemaList = ischema.NewSchemaHandlerFromSchemaList
	// NewSchemaHandlerFromMetadata builds a SchemaHandler from CSV column metadata entries.
	NewSchemaHandlerFromMetadata = ischema.NewSchemaHandlerFromMetadata
	// NewSchemaHandlerFromSchemaHandler copies an existing SchemaHandler.
	NewSchemaHandlerFromSchemaHandler = ischema.NewSchemaHandlerFromSchemaHandler
	// DecodeStatisticsMinMax decodes column chunk min/max statistics according to the schema element.
	DecodeStatisticsMinMax = ischema.DecodeStatisticsMinMax
)

// ValidateSchema checks a tagged struct or pointer, JSON schema string, CSV metadata []string, schema handler or raw schema list without file I/O.
func ValidateSchema(obj any) error {
	return ischema.ValidateSchema(obj)
}
