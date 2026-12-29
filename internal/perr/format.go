package perr

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/parquet-tools/parquet-go/internal/columnpath"
)

// otherCauses mark the failures a file is not to blame for; without one of them, a failure to decode the file is the file's.
var otherCauses = []error{
	ErrExternal, ErrUnsupported, ErrSchemaMismatch, ErrInvalidOption, ErrMissingKey, ErrDecryption, ErrResetRequired,
	context.Canceled, context.DeadlineExceeded,
}

// formatError is implemented by the type of every error a broken file causes, one type for each part of the file.
type formatError interface {
	error
	formatError()
}

// IsFormatError reports whether err already has the type of a broken part, whose message says where that part is.
func IsFormatError(err error) bool {
	var typed formatError
	return errors.As(err, &typed)
}

// FileError decides whether err, met while decoding a file, is the file's fault: if so, it returns what broken builds from it.
// It returns err itself when something else is to blame or a broken part is already named.
func FileError(err error, broken func(error) error) error {
	if err == nil || IsFormatError(err) {
		return err
	}
	for _, cause := range otherCauses {
		if errors.Is(err, cause) {
			return err
		}
	}
	// Callers take io.EOF for the end of the rows, not for a part that ends too early.
	if errors.Is(err, io.EOF) {
		err = EarlyEOF(err)
	}
	return broken(err)
}

// EarlyEOF makes err, whose chain has io.EOF, match io.ErrUnexpectedEOF instead. It still matches everything else in its chain.
func EarlyEOF(err error) error { return &earlyEOF{err: err} }

// earlyEOF has no Unwrap, which would let errors.Is find the io.EOF.
type earlyEOF struct{ err error }

func (e *earlyEOF) Error() string { return fmt.Sprintf("%v: %v", e.err, io.ErrUnexpectedEOF) }

func (e *earlyEOF) Is(target error) bool {
	return target == io.ErrUnexpectedEOF || target != io.EOF && errors.Is(e.err, target)
}

func (e *earlyEOF) As(target any) bool { return errors.As(e.err, target) }

// FooterError reports a broken footer, including the schema and row counts in it, so nothing in the file can be read.
// It matches [ErrInvalidFile].
type FooterError struct {
	Err error // what is wrong with the footer
}

func (e *FooterError) formatError()    {}
func (e *FooterError) Error() string   { return fmt.Sprint(e.Err) }
func (e *FooterError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// ColumnTypeError reports a file column whose declared type the format rules out, so its values have no defined meaning.
// The other columns can still be read by leaving it out. It matches [ErrInvalidFile].
type ColumnTypeError struct {
	Column columnpath.Path // as the reader's schema names it
	Err    error           // what is wrong with the type
}

func (e *ColumnTypeError) formatError() {}
func (e *ColumnTypeError) Error() string {
	return fmt.Sprintf("%s: %v", ChunkName(e.Column, -1), e.Err)
}
func (e *ColumnTypeError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// ColumnChunkError reports a column chunk that is missing, cut short, or not where or what the footer says.
// The other columns can still be read, except that a row group missing a chunk cannot tell which chunk belongs to which column.
// It matches [ErrInvalidFile].
type ColumnChunkError struct {
	Column   columnpath.Path
	RowGroup int32 // -1 if columns differ in length, which does not tell where
	Err      error // what is wrong with the chunk
}

func (e *ColumnChunkError) formatError() {}
func (e *ColumnChunkError) Error() string {
	return fmt.Sprintf("%s: %v", ChunkName(e.Column, e.RowGroup), e.Err)
}
func (e *ColumnChunkError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// PageError reports a page whose header, size, levels, encoding or data is broken, such as one that needs a dictionary its chunk does not have.
// The other columns and the column's earlier pages can still be read. It matches [ErrInvalidFile].
type PageError struct {
	Column   columnpath.Path
	RowGroup int32
	Offset   int64 // where the page starts in the file
	Err      error // what is wrong with the page
}

func (e *PageError) formatError()    {}
func (e *PageError) Error() string   { return pageMessage(e.Column, e.RowGroup, e.Offset, e.Err) }
func (e *PageError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// ChecksumError reports a page that does not match its CRC, or has none where the reader requires one.
// Everything can still be read by ignoring CRCs. It matches [ErrInvalidFile].
type ChecksumError struct {
	Column   columnpath.Path
	RowGroup int32
	Offset   int64 // where the page starts in the file
	Err      error // how the CRC differs
}

func (e *ChecksumError) formatError()    {}
func (e *ChecksumError) Error() string   { return pageMessage(e.Column, e.RowGroup, e.Offset, e.Err) }
func (e *ChecksumError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// UnknownValueError reports columns the file marks UNKNOWN, which allows only nulls, but that hold values.
// The call that returns it also returns everything it read, with those values as stored. It matches [ErrInvalidFile].
type UnknownValueError struct {
	// Columns are the paths of all such columns read, as the reader's schema names them.
	Columns []columnpath.Path
}

func (e *UnknownValueError) formatError() {}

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

func (e *UnknownValueError) Unwrap() error { return ErrInvalidFile }

// VariantError reports a VARIANT column whose shredded parts do not make up valid values.
// The other columns can still be read by leaving it out. It matches [ErrInvalidFile].
type VariantError struct {
	Column columnpath.Path // the VARIANT group
	Err    error           // what is wrong with the parts
}

func (e *VariantError) formatError()    {}
func (e *VariantError) Error() string   { return fmt.Sprintf("%s: %v", ChunkName(e.Column, -1), e.Err) }
func (e *VariantError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// TextError reports a text column that holds bytes other than UTF-8, which readers look for only when told to enforce it.
// Everything can still be read without enforcing it. It matches [ErrInvalidFile].
type TextError struct {
	Column columnpath.Path // only the last name if DecodeStatisticsMinMax returns it, as a schema element does not know its parents
	Err    error           // where the invalid bytes are
}

func (e *TextError) formatError()    {}
func (e *TextError) Error() string   { return fmt.Sprintf("%s: %v", ChunkName(e.Column, -1), e.Err) }
func (e *TextError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// IndexError reports a broken column index, offset index or Bloom filter. All rows can still be read, as reads do not need them.
// It matches [ErrInvalidFile].
type IndexError struct {
	Column   columnpath.Path
	RowGroup int32
	Err      error // what is wrong with the index
}

func (e *IndexError) formatError() {}
func (e *IndexError) Error() string {
	return fmt.Sprintf("%s: %v", ChunkName(e.Column, e.RowGroup), e.Err)
}
func (e *IndexError) Unwrap() []error { return []error{ErrInvalidFile, e.Err} }

// ChunkName names a column chunk in a message, or only its column if rowGroup is negative.
func ChunkName(column columnpath.Path, rowGroup int32) string {
	name := "unnamed column" // a chunk that has neither a schema leaf nor a stored path
	if len(column) > 0 {
		name = "column " + column.String()
	}
	if rowGroup < 0 {
		return name
	}
	return fmt.Sprintf("%s, row group %d", name, rowGroup)
}

func pageMessage(column columnpath.Path, rowGroup int32, offset int64, err error) string {
	return fmt.Sprintf("%s, page at offset %d: %v", ChunkName(column, rowGroup), offset, err)
}
