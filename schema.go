package parquet

import (
	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	ischema "github.com/parquet-tools/parquet-go/internal/schema"
)

// ColumnPath is a []string naming a column by its file field names below the schema root, such as ColumnPath{"address", "city"}.
// Its String method formats the path with dot separators, quoting components that need escaping.
type ColumnPath = columnpath.Path

// SchemaHandler holds a Parquet schema tree (SchemaElements []*format.SchemaElement) and maps elements to [ColumnPath] values.
// Key methods include Lookup, Path, Children, Columns, Leaves, GetColumnNum, GetExName, GetInName, GetType, GetTypes,
// MaxDefinitionLevel, and MaxRepetitionLevel.
type SchemaHandler = ischema.SchemaHandler

// StringToVariableName converts a schema field name to an exported Go identifier.
func StringToVariableName(str string) string {
	return ischema.StringToVariableName(str)
}

// NewSchemaHandlerFromJSON builds a [SchemaHandler] from a JSON schema document.
func NewSchemaHandlerFromJSON(str string) (*SchemaHandler, error) {
	return ischema.NewSchemaHandlerFromJSON(str)
}

// NewSchemaHandlerFromStruct builds a [SchemaHandler] from a pointer to a tagged Go struct.
func NewSchemaHandlerFromStruct(obj any) (*SchemaHandler, error) {
	return ischema.NewSchemaHandlerFromStruct(obj)
}

// NewSchemaHandlerFromSchemaList builds a [SchemaHandler] from raw Thrift schema elements.
func NewSchemaHandlerFromSchemaList(schemas []*format.SchemaElement) (*SchemaHandler, error) {
	return ischema.NewSchemaHandlerFromSchemaList(schemas)
}

// NewSchemaHandlerFromMetadata builds a [SchemaHandler] from CSV column metadata entries.
func NewSchemaHandlerFromMetadata(mds []string) (*SchemaHandler, error) {
	return ischema.NewSchemaHandlerFromMetadata(mds)
}

// NewSchemaHandlerFromSchemaHandler copies an existing [SchemaHandler] and rebuilds its indexes.
func NewSchemaHandlerFromSchemaHandler(sh *SchemaHandler) (*SchemaHandler, error) {
	return ischema.NewSchemaHandlerFromSchemaHandler(sh)
}

// DecodeStatisticsMinMax decodes column chunk min/max statistics according to se, returning nil for absent or invalid bounds.
// To honor [WithByteSlices] and [WithEnforceUTF8], use [Reader.DecodeStatisticsMinMax] or [ColumnReader.DecodeStatisticsMinMax].
func DecodeStatisticsMinMax(se *format.SchemaElement, stats *format.Statistics) (minVal, maxVal any, err error) {
	return ischema.DecodeStatisticsMinMax(se, stats)
}

// ValidateSchema checks a tagged struct or pointer, JSON schema string, CSV metadata []string, [*SchemaHandler], or raw []*format.SchemaElement without file I/O.
func ValidateSchema(obj any) error {
	return ischema.ValidateSchema(obj)
}
