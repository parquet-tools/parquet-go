package writer

import (
	"context"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet-go/internal/marshal"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// JSONRow is an immutable, decoded JSON row ready for JSONWriter.Write.
type JSONRow = marshal.JSONRow

// JSONWriter writes JSON-schema-defined data to parquet files; Decode may run concurrently with Write, Flush, and WriteStop, while all other operations must be serialized.
type JSONWriter struct {
	ParquetWriter
}

// NewJSONWriter creates a JSONWriter from a JSON schema string over w using ctx; the caller retains ownership of w.
func NewJSONWriter(ctx context.Context, jsonSchema string, w io.Writer, opts ...WriterOption) (*JSONWriter, error) {
	res := new(JSONWriter)
	if err := res.initBase(ctx, w, opts...); err != nil {
		return nil, fmt.Errorf("init JSON writer base: %w", err)
	}

	var err error
	res.SchemaHandler, err = schema.NewSchemaHandlerFromJSON(jsonSchema)
	if err != nil {
		return nil, fmt.Errorf("create schema from JSON: %w", err)
	}
	if err = res.start(); err != nil {
		return nil, err
	}
	return res, nil
}

// Decode parses and validates one JSON row (string or []byte) against the writer's schema.
func (w *JSONWriter) Decode(src any) (*JSONRow, error) {
	if w.rowEncoder == nil {
		return nil, perr.Errorf(perr.ErrSchemaMismatch, "schema handler not initialized")
	}
	return w.rowEncoder.DecodeJSON(src, w.valueOptions...)
}

// Write decodes and buffers one JSON row (string, []byte, or *JSONRow) using ctx.
func (w *JSONWriter) Write(ctx context.Context, src any) error {
	if err := w.setContext(ctx); err != nil {
		return err
	}
	if err := w.checkWritable(); err != nil {
		return err
	}
	var err error
	switch row := src.(type) {
	case *JSONRow:
		err = w.rowEncoder.AppendDecodedJSON(row)
	case JSONRow:
		err = fmt.Errorf("JSON row must be string, []byte, or *JSONRow; pass a pointer from Decode")
	default:
		err = w.rowEncoder.AppendJSON(src, w.valueOptions...)
	}
	if err != nil {
		return &perr.RowError{Row: w.rowsAccepted, Err: err}
	}
	w.rowsAccepted++
	return w.maybeAutoFlush()
}
