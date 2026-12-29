package perr

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/columnpath"
)

func TestFileError(t *testing.T) {
	broken := func(err error) error { return &FooterError{Err: err} }
	require.NoError(t, FileError(nil, broken))

	cause := errors.New("bad magic")
	err := FileError(cause, broken)
	require.Equal(t, &FooterError{Err: cause}, err)

	// The part named first is the one at fault, whatever holds it.
	page := fmt.Errorf("read rows: %w", &PageError{Column: columnpath.Path{"a"}, Err: cause})
	require.Equal(t, page, FileError(page, broken))

	for _, other := range otherCauses {
		err := fmt.Errorf("read page: %w", other)
		require.Equal(t, err, FileError(err, broken))
		require.False(t, IsFormatError(err))
	}

	for _, early := range []error{io.EOF, io.ErrUnexpectedEOF} {
		err := FileError(fmt.Errorf("read page: %w", early), broken)
		require.True(t, IsFormatError(err))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NotErrorIs(t, err, io.EOF)
		require.ErrorContains(t, err, "read page: "+early.Error())
	}
}

func TestEarlyEOF(t *testing.T) {
	row := &RowError{Row: 3, Err: io.EOF}
	err := EarlyEOF(fmt.Errorf("read page: %w", errors.Join(ErrUnsupported, row)))
	require.EqualError(t, err, "read page: unsupported parquet feature\nrow 3: EOF: unexpected EOF")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotErrorIs(t, err, io.EOF)

	// Everything else in the chain still matches.
	require.ErrorIs(t, err, ErrUnsupported)
	var got *RowError
	require.ErrorAs(t, err, &got)
	require.Same(t, row, got)
	require.NotErrorIs(t, err, ErrInvalidFile)
	require.False(t, errors.As(err, new(*PageError)))
}

func TestFormatErrorTypes(t *testing.T) {
	cause := errors.New("broken")
	column := columnpath.Path{"a", "c.d"}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&FooterError{Err: cause}, `broken`},
		{&ColumnTypeError{Column: column, Err: cause}, `column a."c.d": broken`},
		{&ColumnChunkError{Column: column, RowGroup: 3, Err: cause}, `column a."c.d", row group 3: broken`},
		{&ColumnChunkError{Column: column, RowGroup: -1, Err: cause}, `column a."c.d": broken`},
		{&PageError{Column: column, RowGroup: 3, Offset: 40, Err: cause}, `column a."c.d", row group 3, page at offset 40: broken`},
		{&ChecksumError{Column: column, RowGroup: 3, Offset: 40, Err: cause}, `column a."c.d", row group 3, page at offset 40: broken`},
		{&VariantError{Column: column, Err: cause}, `column a."c.d": broken`},
		{&TextError{Column: column, Err: cause}, `column a."c.d": broken`},
		{&IndexError{Column: column, RowGroup: 3, Err: cause}, `column a."c.d", row group 3: broken`},
	} {
		t.Run(fmt.Sprintf("%T", tc.err), func(t *testing.T) {
			require.EqualError(t, tc.err, tc.want)
			require.True(t, IsFormatError(tc.err))
			require.ErrorIs(t, tc.err, ErrInvalidFile)
			require.ErrorIs(t, tc.err, cause)
			for _, other := range otherCauses {
				require.NotErrorIs(t, tc.err, other)
			}
		})
	}
}

// TestFormatErrorTypes_Incomplete covers errors that lack what their message is made of.
func TestFormatErrorTypes_Incomplete(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&FooterError{}, "<nil>"},
		{&ColumnTypeError{}, "unnamed column: <nil>"},
		{&ColumnChunkError{RowGroup: 3}, "unnamed column, row group 3: <nil>"},
		{&PageError{}, "unnamed column, row group 0, page at offset 0: <nil>"},
		{&ChecksumError{}, "unnamed column, row group 0, page at offset 0: <nil>"},
		{&VariantError{}, "unnamed column: <nil>"},
		{&TextError{}, "unnamed column: <nil>"},
		{&IndexError{}, "unnamed column, row group 0: <nil>"},
	} {
		t.Run(fmt.Sprintf("%T", tc.err), func(t *testing.T) {
			require.EqualError(t, tc.err, tc.want)
			require.ErrorIs(t, tc.err, ErrInvalidFile)
			require.NotErrorIs(t, tc.err, io.EOF)
			require.False(t, errors.As(tc.err, new(*RowError)))
		})
	}
}

func TestUnknownValueError(t *testing.T) {
	err := error(&UnknownValueError{Columns: []columnpath.Path{{"a", "b"}}})
	require.EqualError(t, err, "column a.b: values stored in an UNKNOWN column, which allows only nulls")
	require.True(t, IsFormatError(err))
	require.ErrorIs(t, err, ErrInvalidFile)
	require.NotErrorIs(t, err, ErrResetRequired)

	err = &UnknownValueError{Columns: []columnpath.Path{{"a", "b"}, {"c.d"}}}
	require.EqualError(t, err, `columns a.b, "c.d": values stored in UNKNOWN columns, which allow only nulls`)
}
