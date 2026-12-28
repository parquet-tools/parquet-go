package schema

import (
	"fmt"

	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schematree"
)

// NewSchemaHandlerFromSchemaHandler checks tree completeness and nonempty, unique sibling names before rebuilding.
func NewSchemaHandlerFromSchemaHandler(sh *SchemaHandler) (*SchemaHandler, error) {
	if sh == nil {
		return nil, perr.Errorf(perr.ErrInvalidOption, "schema handler is nil")
	}
	if err := schematree.Validate(sh.SchemaElements); err != nil {
		return nil, err
	}
	if len(sh.infos) != len(sh.SchemaElements) {
		return nil, fmt.Errorf("schema info count %d does not match element count %d", len(sh.infos), len(sh.SchemaElements))
	}
	for i, info := range sh.infos {
		if info == nil {
			return nil, fmt.Errorf("schema info %d is nil", i)
		}
		if info.InName == "" {
			return nil, fmt.Errorf("schema info %d has empty InName", i)
		}
		if info.ExName == "" {
			return nil, fmt.Errorf("schema info %d has empty ExName", i)
		}
	}
	if err := sh.ValidateUniqueNames(); err != nil {
		return nil, fmt.Errorf("validate column names: %w", err)
	}
	return newSchemaHandlerFromSchemaHandler(sh), nil
}

// Snapshot rebuilds independent indexes and caches for a schema whose elements and tags are already valid.
func Snapshot(sh *SchemaHandler) *SchemaHandler {
	if sh == nil {
		return nil
	}
	return newSchemaHandlerFromSchemaHandler(sh)
}

func newSchemaHandlerFromSchemaHandler(sh *SchemaHandler) *SchemaHandler {
	schemaHandler := &SchemaHandler{
		SchemaElements: common.CloneMetadata(sh.SchemaElements),
		infos:          make([]*Tag, len(sh.SchemaElements)),
	}
	for i := range len(sh.SchemaElements) {
		schemaHandler.infos[i] = new(Tag)
		DeepCopy(sh.infos[i], schemaHandler.infos[i])
	}
	schemaHandler.buildIndexes()
	return schemaHandler
}
