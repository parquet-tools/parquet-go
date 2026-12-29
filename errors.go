package parquet

import (
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// Stable sentinel errors returned by parquet operations for matching with errors.Is.
var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page. Errors matching it have one of the types from [FooterError] to [IndexError], which say what is broken.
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

// Errors for the parts of a broken file. All match [ErrInvalidFile]; errors.As tells which part it is and so what can still be read.
// As far as they apply, their fields are Column, RowGroup, Offset (where the page starts in the file) and Err (what is wrong).
// Column is a path in the reader's Schema(), except from a method that takes a columnChunkIndex, where it is one in the file's schema.
type (
	// FooterError reports a broken footer, including the schema and row counts in it. Nothing in the file can be read.
	FooterError = perr.FooterError

	// ColumnTypeError reports a file column whose declared type the format rules out: a DECIMAL with a bad precision or scale,
	// an INTEGER with a bad bit width, or a FIXED_LEN_BYTE_ARRAY without a positive length. Leaving the column out reads the rest.
	ColumnTypeError = perr.ColumnTypeError

	// ColumnChunkError reports a column chunk that is missing, cut short, or not where or what the footer says.
	// The other columns can still be read, unless the row group is missing a chunk. RowGroup is -1 if columns differ in length, which does not tell where.
	ColumnChunkError = perr.ColumnChunkError

	// PageError reports a page whose header, size, levels, encoding or data is broken. The other columns and the column's earlier pages can still be read.
	PageError = perr.PageError

	// ChecksumError reports a page that does not match its CRC, or has none under [CRCStrict]. [CRCIgnore] reads the page anyway.
	ChecksumError = perr.ChecksumError

	// UnknownValueError reports columns the file marks UNKNOWN, which allows only nulls, but that hold values; Columns lists them.
	// Unlike other read errors, it comes with everything read, including those values as stored, and the next read continues after it.
	UnknownValueError = perr.UnknownValueError

	// VariantError reports a VARIANT column whose shredded parts do not make up valid values. The other columns can still be read.
	VariantError = perr.VariantError

	// TextError reports a text column that holds bytes other than UTF-8, which only a reader with [WithEnforceUTF8] looks for.
	// From DecodeStatisticsMinMax, Column has only the column's own name, as a schema element does not know its parents.
	TextError = perr.TextError

	// IndexError reports a broken column index, offset index or Bloom filter. All rows can still be read.
	IndexError = perr.IndexError
)
