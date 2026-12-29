package parquet

import (
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// Stable sentinel errors returned by parquet operations for matching with errors.Is.
var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page.
	ErrInvalidFile = perr.ErrInvalidFile

	// ErrUnsupported indicates a Parquet feature, encoding, codec, or operation that is not supported.
	ErrUnsupported = perr.ErrUnsupported

	// ErrSchemaMismatch indicates an incompatibility between the file schema and the requested Go type, schema, or column.
	ErrSchemaMismatch = perr.ErrSchemaMismatch

	// ErrInvalidOption indicates an invalid constructor argument or option value.
	ErrInvalidOption = perr.ErrInvalidOption

	// ErrMissingKey indicates an encryption key required to decrypt a footer, column, index, or Bloom filter is unavailable.
	ErrMissingKey = perr.ErrMissingKey

	// ErrDecryption indicates decryption, authentication tag, or signature verification failure.
	ErrDecryption = perr.ErrDecryption

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = perr.ErrWriterClosed

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = perr.ErrIncompleteFile
)

// RowError reports a rejected row and its zero-based position among accepted rows.
type RowError = perr.RowError

// UnknownValueError reports columns the file marks UNKNOWN, which allows only nulls, but that hold values.
// Unlike other read errors, it comes with everything read, including those values as stored, and the next read continues after it.
type UnknownValueError = perr.UnknownValueError

// ColumnTypeError reports a file column whose declared type the format rules out: a DECIMAL with a bad precision or scale,
// an INTEGER with a bad bit width, or a FIXED_LEN_BYTE_ARRAY without a positive length. Leaving the column out reads the rest.
type ColumnTypeError = perr.ColumnTypeError
