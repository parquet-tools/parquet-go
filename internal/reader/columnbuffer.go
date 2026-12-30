package reader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

type ColumnBufferType struct {
	r            io.ReaderAt
	fileSize     int64
	ThriftReader *thrift.TBufferedTransport

	Footer        *format.FileMetaData
	SchemaHandler *schema.SchemaHandler

	index         int32 // the leaf of SchemaHandler read
	RowGroupIndex int64
	ColumnOrdinal int16
	ChunkHeader   *format.ColumnChunk

	ChunkReadValues int64

	DictPage               *layout.Page
	pendingPage            *layout.Page
	discardRowContinuation bool

	DataTable        *layout.Table
	DataTableNumRows int64

	PageReadOptions layout.PageReadOptions
	Reader          *ParquetReader
	source          *columnBufferReader // what ThriftReader reads from
	pageOffset      int64               // where the page read last starts

	caseInsensitive bool
	fileSchema      func() *schema.SchemaHandler // footer schema lookup
	leafOrdinal     int                          // position of the file leaf read, and of its chunk in each row group
	onlyNulls       bool                         // the file marks the leaf UNKNOWN

	// dataTableNumRowsNormalized records that DataTableNumRows got its one-time increment to the
	// real count, so calls past the end or a skip then read cannot add phantom rows.
	dataTableNumRowsNormalized bool
	// indexedPagesRemaining counts the pages left on an offset-index cursor, zero for none;
	// reaching zero marks the chunk consumed despite skipped pages.
	indexedPagesRemaining    int
	indexedDictionaryPending bool
	// cursorInvalid marks a cursor that a failed column read or skip left at an unknown row.
	cursorInvalid bool
	// prefetchRowGroup is the row group Reader's prefetch sees the column in, guarded by Reader.prefetchMu.
	prefetchRowGroup int64
}

// NewColumnBuffer opens the leaf column at path of schemaHandler over r of byte length size.
func NewColumnBuffer(r io.ReaderAt, size int64, footer *format.FileMetaData, schemaHandler *schema.SchemaHandler, path columnpath.Path, opts *layout.PageReadOptions) (*ColumnBufferType, error) {
	if err := checkColumnBufferInputs(r, size, footer, schemaHandler); err != nil {
		return nil, err
	}
	index, err := schema.LookupLeaf(schemaHandler, path)
	if err != nil {
		return nil, err
	}
	fileSchema := sync.OnceValue(func() *schema.SchemaHandler {
		// A missing file schema leaves column lookup to the supplied handler.
		sh, _ := newFileSchemaHandler(footer)
		return sh
	})
	return newColumnBuffer(r, size, footer, schemaHandler, fileSchema, nil, index, opts, false)
}

// checkColumnBufferInputs rejects the arguments no column buffer can read from.
func checkColumnBufferInputs(r io.ReaderAt, size int64, footer *format.FileMetaData, schemaHandler *schema.SchemaHandler) error {
	switch {
	case common.IsNil(r):
		return perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	case size < 0:
		return perr.Errorf(perr.ErrInvalidOption, "negative file size %d", size)
	case footer == nil:
		return fmt.Errorf("footer is nil")
	case schemaHandler == nil:
		return perr.Errorf(perr.ErrInvalidOption, "schema handler is nil")
	}
	return nil
}

// newColumnBuffer opens the leaf at index of schemaHandler; a nil mapping marks a standalone buffer.
func newColumnBuffer(r io.ReaderAt, size int64, footer *format.FileMetaData, schemaHandler *schema.SchemaHandler, fileSchema func() *schema.SchemaHandler, mapping *columnSchemaMapping, index int32, opts *layout.PageReadOptions, caseInsensitive bool) (*ColumnBufferType, error) {
	if err := checkColumnBufferInputs(r, size, footer, schemaHandler); err != nil {
		return nil, err
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if !schema.IsLeaf(schemaHandler, index) {
		return nil, fmt.Errorf("schema element %d is not a leaf column", index)
	}
	// Catch a bad schema before any page decodes against it.
	if _, err := schemaHandler.GetType(index); err != nil {
		return nil, fmt.Errorf("get type for %s: %w", columnDisplayName(schemaHandler, index), err)
	}
	var opt layout.PageReadOptions
	if opts != nil {
		opt = *opts
	}
	res := &ColumnBufferType{
		r:                r,
		fileSize:         size,
		Footer:           footer,
		SchemaHandler:    schemaHandler,
		index:            index,
		DataTableNumRows: -1,
		PageReadOptions:  opt,
		caseInsensitive:  caseInsensitive,
		fileSchema:       fileSchema,
	}
	res.PageReadOptions.StartPage = res.startPage

	standalone := mapping == nil
	if standalone {
		mapping = &columnSchemaMapping{positional: true}
	}
	res.leafOrdinal = mapping.leafOrdinal(schemaHandler, fileSchema, index, caseInsensitive)
	// A file without row groups has no data to misread.
	if len(footer.GetRowGroups()) > 0 {
		// Comparing schemas would report a broken file leaf as a mismatch, so check the leaf first.
		err := res.validateFileLeaf()
		switch {
		case err != nil:
		case standalone:
			err = res.validateStandaloneColumn()
		default:
			err = mapping.validate(schemaHandler, fileSchema, index, caseInsensitive)
		}
		if err != nil {
			return nil, err
		}
	}
	if err := res.context().Err(); err != nil {
		return nil, fmt.Errorf("column %s: %w", columnDisplayName(schemaHandler, index), err)
	}
	// A hidden column opens, as in Arrow and parquet-java, and fails when it is read.
	var hidden *deferredChunkError
	if err := res.advanceRowGroup(); err != nil && err != io.EOF && !errors.As(err, &hidden) {
		closeColumnBuffer(res)
		return nil, res.withColumn(fmt.Errorf("advance to first row group: %w", err))
	}
	return res, nil
}

// deferredChunkError marks a hidden chunk, which a buffer can open but not read.
type deferredChunkError struct{ err error }

func (e *deferredChunkError) Error() string { return e.err.Error() }
func (e *deferredChunkError) Unwrap() error { return e.err }

func (cbt *ColumnBufferType) NextRowGroup() error {
	return cbt.advanceRowGroup()
}

// chunkIndex returns the position of the column's chunk in row group rowGroup, or -1 when it has none.
func (cbt *ColumnBufferType) chunkIndex(rowGroup int64) (int, error) {
	var file *schema.SchemaHandler
	if cbt.fileSchema != nil {
		file = cbt.fileSchema()
	}
	i, err := locateChunk(cbt.Footer.RowGroups[rowGroup].GetColumns(), file, cbt.leafOrdinal, func(path []string) bool {
		return columnPathToIndex(cbt.SchemaHandler, cbt.fileSchema, path, cbt.caseInsensitive) == cbt.index
	})
	if err != nil {
		return i, chunkRef{column: schema.ColumnPath(cbt.SchemaHandler, cbt.index), rowGroup: int32(rowGroup)}.chunkError(err)
	}
	return i, nil
}

func (cbt *ColumnBufferType) advanceRowGroup() error {
	if cbt.Footer == nil {
		return io.EOF
	}

	rowGroups := cbt.Footer.GetRowGroups()
	ln := int64(len(rowGroups))
	if cbt.RowGroupIndex >= ln {
		// Raise the one-less DataTableNumRows once while rows are buffered, but always set the flag,
		// or a later read could raise a count ReadRows reset to 0 into a phantom row.
		if ln > 0 {
			if !cbt.dataTableNumRowsNormalized && cbt.DataTableNumRows >= 0 {
				cbt.DataTableNumRows++
			}
			cbt.dataTableNumRowsNormalized = true
		}
		return io.EOF
	}

	// A hidden chunk fails before the cursor moves, so every later read stops on it, never past it.
	i, err := cbt.chunkIndex(cbt.RowGroupIndex)
	if err == nil && i >= 0 && hiddenChunk(rowGroups[cbt.RowGroupIndex].GetColumns()[i]) {
		return &deferredChunkError{err: cbt.Reader.hiddenChunkError(cbt.context(), rowGroups[cbt.RowGroupIndex].GetColumns()[i])}
	}
	cbt.RowGroupIndex++
	if cbt.Reader != nil {
		cbt.Reader.moveChunk(cbt, cbt.RowGroupIndex-2, cbt.RowGroupIndex-1)
	}

	if err != nil {
		return err
	}
	if i < 0 {
		return perr.Errorf(perr.ErrSchemaMismatch, "[NextRowGroup] Column not found: %v", columnDisplayName(cbt.SchemaHandler, cbt.index))
	}

	return cbt.chunkError(cbt.openChunk(rowGroups[cbt.RowGroupIndex-1], i))
}

// openChunk points the cursor at the start of the chunk at position i of rowGroup.
func (cbt *ColumnBufferType) openChunk(rowGroup *format.RowGroup, i int) error {
	columnChunks := rowGroup.GetColumns()
	cbt.ChunkHeader = columnChunks[i]
	cbt.ColumnOrdinal = int16(i)
	if cbt.Reader != nil {
		if err := cbt.Reader.configureOptionalPageDecryptor(cbt, rowGroup, int16(i)); err != nil {
			return fmt.Errorf("configure page decryptor: %w", err)
		}
	}
	if err := checkSameFile(columnChunks[i]); err != nil {
		return err
	}

	offset := columnChunks[i].MetaData.DataPageOffset
	if columnChunks[i].MetaData.DictionaryPageOffset != nil {
		offset = *columnChunks[i].MetaData.DictionaryPageOffset
	}
	if offset < 0 {
		return fmt.Errorf("negative column chunk offset %d", offset)
	}

	if cbt.ThriftReader != nil {
		_ = cbt.ThriftReader.Close()
	}

	meta := cbt.readMetaData()
	chunkSize := meta.GetTotalCompressedSize()
	if chunkSize == 0 && meta.GetNumValues() > 0 && meta.GetTotalUncompressedSize() != 0 {
		return fmt.Errorf("truncated column chunk: zero compressed bytes for uncompressed size %d: %w", meta.GetTotalUncompressedSize(), io.ErrUnexpectedEOF)
	}
	if chunkSize < 0 {
		return fmt.Errorf("column chunk compressed size is negative: %d", chunkSize)
	}
	// Defense in depth for callers that construct ColumnBufferType directly without validateRowCounts.
	if meta.GetNumValues() < 0 {
		return fmt.Errorf("column chunk num_values is negative: %d", meta.GetNumValues())
	}
	if rowGroup.GetNumRows() > 0 && meta.GetNumValues() == 0 {
		return fmt.Errorf("column chunk num_values is 0 for %d rows", rowGroup.GetNumRows())
	}
	if offset > math.MaxInt64-chunkSize {
		return fmt.Errorf("column chunk range overflows int64: offset=%d size=%d", offset, chunkSize)
	}
	cbt.source = &columnBufferReader{buffer: cbt, offset: offset, remaining: chunkSize, endsChunk: true}
	cbt.ThriftReader = newThriftReader(cbt.source)
	cbt.ChunkReadValues = 0
	cbt.DictPage = nil
	cbt.pendingPage = nil
	cbt.discardRowContinuation = false
	cbt.indexedPagesRemaining = 0
	cbt.indexedDictionaryPending = false
	return nil
}

func (cbt *ColumnBufferType) context() context.Context {
	if cbt.PageReadOptions.Context == nil {
		return context.Background()
	}
	return cbt.PageReadOptions.Context
}

// readMetaData returns the metadata of the chunk being read, or nil before the first.
func (cbt *ColumnBufferType) readMetaData() *format.ColumnMetaData {
	if cbt.ChunkHeader == nil {
		return nil
	}
	return cbt.ChunkHeader.MetaData
}

// columnDisplayName formats the file path of the element at index of sh for a message.
func columnDisplayName(sh *schema.SchemaHandler, index int32) string {
	return schema.Display(sh, index)
}
