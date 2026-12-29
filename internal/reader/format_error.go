package reader

import (
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// chunkRef names a column chunk in the errors about it. Its methods return an error as [perr.FileError] does.
type chunkRef struct {
	column   columnpath.Path
	rowGroup int32
}

func (c chunkRef) chunkError(err error) error {
	return perr.FileError(err, func(err error) error {
		return &perr.ColumnChunkError{Column: c.column, RowGroup: c.rowGroup, Err: err}
	})
}

// pageError reports the page that starts at offset.
func (c chunkRef) pageError(offset int64, err error) error {
	return perr.FileError(err, func(err error) error {
		if errors.Is(err, layout.ErrChecksum) {
			return &perr.ChecksumError{Column: c.column, RowGroup: c.rowGroup, Offset: offset, Err: err}
		}
		return &perr.PageError{Column: c.column, RowGroup: c.rowGroup, Offset: offset, Err: err}
	})
}

func (c chunkRef) indexError(err error) error {
	return perr.FileError(err, func(err error) error {
		return &perr.IndexError{Column: c.column, RowGroup: c.rowGroup, Err: err}
	})
}

func footerError(err error) error {
	return perr.FileError(err, func(err error) error { return &perr.FooterError{Err: err} })
}

// readerChunk names a row group's chunk for the leaf column at index in the reader's schema, for calls that take such an index.
func (pr *ParquetReader) readerChunk(rowGroup int, index int32) chunkRef {
	return chunkRef{column: schema.ColumnPath(pr.SchemaHandler, index), rowGroup: int32(rowGroup)}
}

// fileChunk names the chunk at position column of a row group by the file's schema, for calls that take such a position: the reader's schema may not have the column.
func (pr *ParquetReader) fileChunk(rowGroup, column int) chunkRef {
	return chunkRef{column: fileColumnPath(pr.fileSchemaHandler(), pr.Footer.RowGroups[rowGroup].Columns, column), rowGroup: int32(rowGroup)}
}

// fileColumnPath returns the path of the file leaf that the chunk at position column holds, or the path the chunk states if there are more chunks than leaves.
func fileColumnPath(file *schema.SchemaHandler, chunks []*format.ColumnChunk, column int) columnpath.Path {
	if file != nil {
		if leaves := schema.Leaves(file); column < len(leaves) {
			return schema.ColumnPath(file, leaves[column])
		}
	}
	if chunk := chunks[column]; chunk != nil {
		if chunk.MetaData != nil {
			return chunk.MetaData.PathInSchema
		}
		return hiddenChunkPath(chunk)
	}
	return nil
}

// chunkRef names the chunk being read, which RowGroupIndex is one past.
func (cbt *ColumnBufferType) chunkRef() chunkRef {
	return chunkRef{column: schema.ColumnPath(cbt.SchemaHandler, cbt.index), rowGroup: int32(cbt.RowGroupIndex - 1)}
}

func (cbt *ColumnBufferType) chunkError(err error) error {
	if err == nil {
		return nil
	}
	return cbt.chunkRef().chunkError(err)
}

// pageError reports the page read last.
func (cbt *ColumnBufferType) pageError(err error) error {
	if err == nil {
		return nil
	}
	return cbt.chunkRef().pageError(cbt.pageOffset, err)
}

// startPage notes where the page about to be read starts, for [ColumnBufferType.pageError]: what source has read, less what ThriftReader still holds.
func (cbt *ColumnBufferType) startPage() {
	cbt.pageOffset = cbt.source.offset - int64(cbt.ThriftReader.Reader.Buffered())
}

// withColumn adds the column to err unless its type names it.
func (cbt *ColumnBufferType) withColumn(err error) error {
	if perr.IsFormatError(err) {
		return err
	}
	return fmt.Errorf("column %s: %w", columnDisplayName(cbt.SchemaHandler, cbt.index), err)
}
