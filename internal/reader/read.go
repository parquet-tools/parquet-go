package reader

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"

	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/marshal"
)

// forbidsAny reports whether the file allows only nulls in the column but values holds anything else.
func (cbt *ColumnBufferType) forbidsAny(values []any) bool {
	return cbt.onlyNulls && slices.ContainsFunc(values, func(v any) bool { return v != nil })
}

// Read reads rows using ctx; a batch that fails to unmarshal is still consumed and dst is left unchanged, but a [perr.UnknownValueError] comes with the rows. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) Read(ctx context.Context, dstInterface any) error {
	_, err := pr.ReadRows(ctx, dstInterface)
	return err
}

// ReadRows reads as [ParquetReader.Read] does and also reports whether dst holds the rows, which err cannot tell, as it may wrap any error of the source.
func (pr *ParquetReader) ReadRows(ctx context.Context, dstInterface any) (delivered bool, err error) {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return false, err
	}
	return pr.read(dstInterface)
}

// ReadByNumber reads up to maxReadNumber objects using ctx, which a [perr.UnknownValueError] comes with. See [ErrResetRequired] for cursor recovery.
func (pr *ParquetReader) ReadByNumber(ctx context.Context, maxReadNumber int) ([]any, error) {
	if err := pr.setRowCursorContext(ctx); err != nil {
		return nil, err
	}
	if maxReadNumber < 0 {
		return nil, fmt.Errorf("negative maxReadNumber: %d", maxReadNumber)
	}

	var err error
	if pr.ObjType == nil {
		if pr.ObjType, err = pr.inferredType(); err != nil {
			return nil, fmt.Errorf("get type: %w", err)
		}
	}

	vs := reflect.MakeSlice(reflect.SliceOf(pr.ObjType), maxReadNumber, maxReadNumber)
	res := reflect.New(vs.Type())
	res.Elem().Set(vs)

	delivered, err := pr.ReadRows(ctx, res.Interface())
	if !delivered {
		return nil, fmt.Errorf("read by number: %w", err)
	}

	ln := res.Elem().Len()
	ret := make([]any, ln)
	for i := range ln {
		ret[i] = res.Elem().Index(i).Interface()
	}
	return ret, err
}

func (pr *ParquetReader) read(dstInterface any) (delivered bool, err error) {
	ptr := reflect.ValueOf(dstInterface)
	if ptr.Kind() != reflect.Pointer || ptr.Elem().Kind() != reflect.Slice {
		return false, fmt.Errorf("read destination must be a non-nil pointer to a slice, got %T", dstInterface)
	}
	dst := ptr.Elem()
	num := dst.Len()
	if num <= 0 {
		return true, nil
	}
	leaves := schema.Leaves(pr.SchemaHandler)
	if len(leaves) == 0 {
		pr.readNoColumnRows(dst)
		return true, nil
	}
	tables := make([]*layout.Table, len(leaves))
	num, err = pr.fetchColumnData(num, tables)
	if err != nil {
		return false, fmt.Errorf("fetch column data: %w", err)
	}
	if num == 0 {
		dst.SetLen(0)
		return true, nil
	}
	// Every column fetched the batch, so consuming it on an unmarshal error keeps them aligned, as in v3.13.2.
	if pr.enforceUTF8 {
		for leaf, table := range tables {
			if table == nil {
				continue
			}
			// A projection can request text as unannotated bytes.
			se := table.Schema
			if ordinal := pr.ColumnBuffers[leaf].leafOrdinal; ordinal >= 0 {
				elements := pr.columnSchema.leafPaths[ordinal]
				se = elements[len(elements)-1]
			}
			if err := types.ValidateTextValues(se, table.Values); err != nil {
				return false, &perr.TextError{Column: schema.ColumnPath(pr.SchemaHandler, pr.ColumnBuffers[leaf].index), Err: err}
			}
		}
	}
	if err := pr.unmarshalToResult(num, tables, dstInterface); err != nil {
		return false, err
	}
	var unknown []columnpath.Path
	for leaf, table := range tables {
		if table != nil && pr.ColumnBuffers[leaf].forbidsAny(table.Values) {
			unknown = append(unknown, schema.ColumnPath(pr.SchemaHandler, pr.ColumnBuffers[leaf].index))
		}
	}
	if len(unknown) > 0 {
		return true, &perr.UnknownValueError{Columns: unknown}
	}
	return true, nil
}

// readNoColumnRows fills dst with empty rows, since a schema without columns
// records its rows only in the footer's row count.
func (pr *ParquetReader) readNoColumnRows(dst reflect.Value) {
	n := min(int64(dst.Len()), pr.noColumnRowsLeft())
	pr.noColumnRowsRead += n
	dst.SetLen(int(n))
	for i := range dst.Len() {
		dst.Index(i).SetZero()
	}
}

// noColumnRowsLeft is clamped at zero because Footer is exported and may have been altered after validation.
func (pr *ParquetReader) noColumnRowsLeft() int64 {
	return max(pr.GetNumRows()-pr.noColumnRowsRead, 0)
}

// fetchColumnData reads num rows of each open column into tables, by leaf ordinal, and returns how many each had; it returns them all on failure.
func (pr *ParquetReader) fetchColumnData(num int, tables []*layout.Table) (int, error) {
	// Each column fills only its own slot, so the goroutines need no lock.
	var rows atomic.Int64
	rows.Store(-1)
	_, err := pr.visitColumns(func(leaf int) error {
		table, n, err := pr.ColumnBuffers[leaf].ReadRows(int64(num))
		if err != nil {
			return err
		}
		tables[leaf] = table
		// Unequal counts would pair values of different rows or leave fields zero, depending on WithNP.
		if !rows.CompareAndSwap(-1, n) && rows.Load() != n {
			column := chunkRef{column: schema.ColumnPath(pr.SchemaHandler, pr.ColumnBuffers[leaf].index), rowGroup: -1}
			return column.chunkError(fmt.Errorf("%d rows where another column has %d", n, rows.Load()))
		}
		return nil
	})
	if err != nil && !pr.resetRequired {
		for leaf, batch := range tables {
			if batch != nil {
				pr.ColumnBuffers[leaf].unreadRows(batch)
			}
		}
	}
	if err != nil {
		return 0, err
	}
	return int(max(rows.Load(), 0)), nil
}

func (pr *ParquetReader) unmarshalToResult(num int, tables []*layout.Table, dstInterface any) error {
	ot := reflect.TypeOf(dstInterface).Elem().Elem()
	delta, n := splitRows(num, pr.np)
	parts := make([]reflect.Value, n)
	err := runParts(len(parts), func(c int) error {
		parts[c] = reflect.New(reflect.SliceOf(ot))
		return marshal.Unmarshal(tables, c*delta, min((c+1)*delta, num), parts[c].Interface(), pr.SchemaHandler)
	})
	if err != nil {
		return err
	}

	dstValue := reflect.ValueOf(dstInterface).Elem()
	dstValue.SetLen(0)
	for _, part := range parts {
		dstValue.Set(reflect.AppendSlice(dstValue, part.Elem()))
	}
	return nil
}

// splitRows divides num rows into parts of delta rows, the last holding the rest, so none of its at most np parts is empty.
func splitRows(num int, np int64) (delta, parts int) {
	delta = int((int64(num)-1)/np + 1)
	return delta, (num-1)/delta + 1
}

// runParts calls part for each index below n and returns the first error, on the calling goroutine when n is 1.
func runParts(n int, part func(int) error) error {
	if n == 1 {
		return part(0)
	}
	var g errgroup.Group
	for c := range n {
		g.Go(func() error { return part(c) })
	}
	return g.Wait()
}
