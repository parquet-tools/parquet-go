// Package perr defines sentinel errors shared by internal packages and re-exported by package parquet.
package perr

import (
	"errors"
	"fmt"
	"strings"

	"github.com/parquet-tools/parquet-go/internal/columnpath"
)

var (
	// ErrInvalidFile indicates a malformed, truncated, or corrupt Parquet file or page.
	ErrInvalidFile = errors.New("invalid parquet file")

	// ErrUnsupported indicates a Parquet feature, encoding, codec, or operation that is not supported.
	ErrUnsupported = errors.New("unsupported parquet feature")

	// ErrSchemaMismatch indicates an incompatibility between the file schema and the requested Go type, schema, or column.
	ErrSchemaMismatch = errors.New("parquet schema mismatch")

	// ErrInvalidOption indicates an invalid constructor argument or option value.
	ErrInvalidOption = errors.New("invalid parquet option")

	// ErrMissingKey indicates an encryption key required to decrypt a footer, column, index, or Bloom filter is unavailable.
	ErrMissingKey = errors.New("decryption key required")

	// ErrDecryption indicates decryption, authentication tag, or signature verification failure.
	ErrDecryption = errors.New("parquet decryption failed")

	// ErrResetRequired indicates a reader cursor was invalidated after an error and must be Reset before further reads.
	ErrResetRequired = errors.New("reader cursor is invalid; reset required")

	// ErrWriterClosed indicates an operation was attempted on a writer that has already been closed.
	ErrWriterClosed = errors.New("writer is closed")

	// ErrIncompleteFile indicates a write or flush to the underlying output failed and the resulting file is incomplete.
	ErrIncompleteFile = errors.New("file is incomplete after write error")
)

// RowError reports a row rejected during Write along with its zero-based position.
type RowError struct {
	Row int64
	Err error
}

func (e *RowError) Error() string {
	return fmt.Sprintf("row %d: %v", e.Row, e.Err)
}

func (e *RowError) Unwrap() error {
	return e.Err
}

// UnknownValueError reports columns the file marks UNKNOWN, which allows only nulls, but that hold values.
// The call that returns it also returns everything it read, with those values as stored. It matches [ErrInvalidFile].
type UnknownValueError struct {
	// Columns are the paths of all such columns read, as the reader's schema names them.
	Columns []columnpath.Path
}

func (e *UnknownValueError) Error() string {
	names := make([]string, len(e.Columns))
	for i, column := range e.Columns {
		names[i] = column.String()
	}
	if len(names) > 1 {
		return fmt.Sprintf("columns %s: values stored in UNKNOWN columns, which allow only nulls", strings.Join(names, ", "))
	}
	return fmt.Sprintf("column %s: values stored in an UNKNOWN column, which allows only nulls", strings.Join(names, ", "))
}

func (e *UnknownValueError) Unwrap() error {
	return ErrInvalidFile
}

// ColumnTypeError reports a file column whose declared type the format rules out, so its values have no defined meaning.
// The other columns can still be read by leaving it out. It matches [ErrInvalidFile].
type ColumnTypeError struct {
	Column columnpath.Path // as the reader's schema names it
	Err    error           // what is wrong with the type
}

func (e *ColumnTypeError) Error() string {
	return fmt.Sprintf("column %s: %v", e.Column, e.Err)
}

func (e *ColumnTypeError) Unwrap() []error {
	return []error{ErrInvalidFile, e.Err}
}

type taggedError struct {
	sentinel error
	err      error
}

func (e *taggedError) Error() string {
	return e.err.Error()
}

func (e *taggedError) Unwrap() []error {
	return []error{e.sentinel, e.err}
}

// Wrap associates sentinel with err for errors.Is matching without altering err's message.
func Wrap(sentinel, err error) error {
	if err == nil {
		return nil
	}
	return &taggedError{sentinel: sentinel, err: err}
}

// Errorf formats an error and associates sentinel with it for errors.Is matching without prepending sentinel text.
func Errorf(sentinel error, format string, args ...any) error {
	return &taggedError{sentinel: sentinel, err: fmt.Errorf(format, args...)}
}
