package parquet

import (
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// Stable sentinel errors returned by parquet operations for matching with errors.Is.
var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page.
	// Errors matching it have one of the concrete types [FooterError], [ColumnTypeError], [ColumnChunkError],
	// [PageError], [ChecksumError], [UnknownValueError], [VariantError], [TextError], or [IndexError].
	ErrInvalidFile = perr.ErrInvalidFile

	// ErrUnsupported indicates a Parquet feature, encoding, codec, or operation that is not supported.
	ErrUnsupported = perr.ErrUnsupported

	// ErrSchemaMismatch indicates an incompatibility between the file schema and the requested Go type, schema, or column.
	ErrSchemaMismatch = perr.ErrSchemaMismatch

	// ErrInvalidOption indicates an invalid constructor argument or option value.
	ErrInvalidOption = perr.ErrInvalidOption

	// ErrMissingKey indicates an encryption key required to decrypt a footer, column, index, or Bloom filter is unavailable.
	ErrMissingKey = perr.ErrMissingKey

	// ErrColumnKeyRequired is an alias of [ErrMissingKey], reporting a missing decryption key for an encrypted footer or column.
	ErrColumnKeyRequired = perr.ErrMissingKey

	// ErrDecryption indicates decryption, authentication tag, or signature verification failure.
	ErrDecryption = perr.ErrDecryption

	// ErrResetRequired indicates a reader cursor was invalidated after an error and blocks reads or skips until Reset (or [Reader.SetSchemaFromJSON]).
	ErrResetRequired = perr.ErrResetRequired

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = perr.ErrWriterClosed

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = perr.ErrIncompleteFile
)

// RowError reports a rejected row and its zero-based position among accepted rows.
// Fields: Row (int64) and Err (error).
type RowError = perr.RowError

// FooterError reports a broken footer, including the schema and row counts in it. Nothing in the file can be read.
// Matches [ErrInvalidFile]; fields: Err (error).
type FooterError = perr.FooterError

// ColumnTypeError reports a file column whose declared type the format rules out: a DECIMAL with a bad precision or scale,
// an INTEGER with a bad bit width, or a FIXED_LEN_BYTE_ARRAY without a positive length. Leaving the column out reads the rest.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath] in the reader's Schema) and Err (error).
type ColumnTypeError = perr.ColumnTypeError

// ColumnChunkError reports a column chunk that is missing, cut short, or not where or what the footer says.
// The other columns can still be read, unless the row group is missing a chunk.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath]), RowGroup (int32; -1 if columns differ in length), and Err (error).
type ColumnChunkError = perr.ColumnChunkError

// PageError reports a page whose header, size, levels, encoding or data is broken. The other columns and the column's earlier pages can still be read.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath]), RowGroup (int32), Offset (int64, page start in the file), and Err (error).
type PageError = perr.PageError

// ChecksumError reports a page that does not match its CRC, or has none under [CRCStrict]. [CRCIgnore] reads the page anyway.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath]), RowGroup (int32), Offset (int64, page start in the file), and Err (error).
type ChecksumError = perr.ChecksumError

// UnknownValueError reports columns the file marks UNKNOWN, which allows only nulls, but that hold values.
// Unlike other read errors, it comes with everything read, including those values as stored, and the next read continues after it.
// Matches [ErrInvalidFile]; fields: Columns ([]ColumnPath in the reader's Schema).
type UnknownValueError = perr.UnknownValueError

// VariantError reports a VARIANT column whose shredded parts do not make up valid values. The other columns can still be read.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath]) and Err (error).
type VariantError = perr.VariantError

// TextError reports a text column that holds bytes other than UTF-8, which only a reader with [WithEnforceUTF8] looks for.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath]; only the column's own name from DecodeStatisticsMinMax) and Err (error).
type TextError = perr.TextError

// IndexError reports a broken column index, offset index or Bloom filter. All rows can still be read.
// Matches [ErrInvalidFile]; fields: Column ([ColumnPath] in the file's schema for chunk-index methods), RowGroup (int32), and Err (error).
type IndexError = perr.IndexError
