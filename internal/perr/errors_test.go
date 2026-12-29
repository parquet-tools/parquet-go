package perr

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/columnpath"
)

func TestTaggedErrors(t *testing.T) {
	require.Nil(t, Wrap(ErrInvalidFile, nil))

	cause := context.Canceled
	wrapped := Wrap(ErrInvalidFile, cause)
	require.Equal(t, cause.Error(), wrapped.Error())
	require.ErrorIs(t, wrapped, ErrInvalidFile)
	require.ErrorIs(t, wrapped, context.Canceled)
	require.NotErrorIs(t, wrapped, ErrUnsupported)

	formatted := Errorf(ErrSchemaMismatch, "bad col %s: %w", "id", cause)
	require.Equal(t, "bad col id: context canceled", formatted.Error())
	require.ErrorIs(t, formatted, ErrSchemaMismatch)
	require.ErrorIs(t, formatted, context.Canceled)

	re := &RowError{Row: 7, Err: cause}
	require.Equal(t, "row 7: context canceled", re.Error())
	require.ErrorIs(t, re, context.Canceled)
}

func TestUnknownValueError(t *testing.T) {
	err := error(&UnknownValueError{Columns: []columnpath.Path{{"a", "b"}}})
	require.EqualError(t, err, "column a.b: values stored in an UNKNOWN column, which allows only nulls")
	require.ErrorIs(t, err, ErrInvalidFile)
	require.NotErrorIs(t, err, ErrResetRequired)

	err = &UnknownValueError{Columns: []columnpath.Path{{"a", "b"}, {"c.d"}}}
	require.EqualError(t, err, `columns a.b, "c.d": values stored in UNKNOWN columns, which allow only nulls`)
}

func TestColumnTypeError(t *testing.T) {
	cause := errors.New("invalid INTEGER bit width 24")
	err := error(&ColumnTypeError{Column: columnpath.Path{"a", "c.d"}, Err: cause})
	require.EqualError(t, err, `column a."c.d": invalid INTEGER bit width 24`)
	require.ErrorIs(t, err, ErrInvalidFile)
	require.ErrorIs(t, err, cause)
	require.NotErrorIs(t, err, ErrSchemaMismatch)
}
