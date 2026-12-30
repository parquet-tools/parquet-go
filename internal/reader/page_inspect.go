package reader

import (
	"context"
	"errors"
	"fmt"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/pio"
)

// inspectChunk opens the column chunk at position colIndex of a row group for page inspection.
func (pr *ParquetReader) inspectChunk(ctx context.Context, rgIndex, colIndex int) (*inspectedChunk, error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}
	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}
	chunk := &inspectedChunk{chunkRef: pr.fileChunk(rgIndex, colIndex), column: rg.Columns[colIndex], maxPageSize: pr.resolvedMaxPageSize()}
	if chunk.column == nil {
		return nil, chunk.chunkError(errNoChunkMetadata)
	}
	err := checkSameFile(chunk.column)
	if err != nil {
		return nil, err
	}
	if chunk.decryptor, err = pr.pageInspectionDecryptor(ctx, rg, chunk.column, int16(rgIndex), int16(colIndex)); err != nil {
		return nil, chunk.chunkError(err)
	}
	// A page must not run into what follows its chunk; a range that is invalid is reported when it is read.
	end := pr.fileSize
	if meta := chunk.column.GetMetaData(); meta != nil {
		if _, chunkEnd, err := indexedChunkRange(meta); err == nil {
			end = min(end, chunkEnd)
		}
	}
	if chunk.file, err = pio.NewSectionReader(ctx, pr.readerAt(), 0, end); err != nil {
		return nil, err
	}
	return chunk, nil
}

// GetAllPageHeaders returns metadata for all pages in a column chunk using ctx; an error comes with the pages that could be read.
func (pr *ParquetReader) GetAllPageHeaders(ctx context.Context, rgIndex, colIndex int) ([]PageHeaderInfo, error) {
	chunk, err := pr.inspectChunk(ctx, rgIndex, colIndex)
	if err != nil {
		return nil, err
	}
	return chunk.readPageHeaders(ctx)
}

// GetFirstDataPageHeader returns first-page metadata in a column chunk using ctx; an error comes with the page if it was read.
func (pr *ParquetReader) GetFirstDataPageHeader(ctx context.Context, rgIndex, colIndex int) (*PageHeaderInfo, error) {
	chunk, err := pr.inspectChunk(ctx, rgIndex, colIndex)
	if err != nil {
		return nil, err
	}
	return chunk.readFirstDataPageHeader(ctx)
}

// ReadDictionaryPageValues reads column dictionary values using ctx.
func (pr *ParquetReader) ReadDictionaryPageValues(ctx context.Context, rgIndex, colIndex int) ([]interface{}, error) {
	chunk, err := pr.inspectChunk(ctx, rgIndex, colIndex)
	if err != nil {
		return nil, err
	}
	meta := chunk.column.GetMetaData()
	if meta == nil {
		return nil, chunk.chunkError(errNoChunkMetadata)
	}
	hasOffset := meta.IsSetDictionaryPageOffset()
	offset := meta.GetDictionaryPageOffset()
	if !hasOffset {
		if meta.GetNumValues() == 0 && meta.GetTotalCompressedSize() == 0 {
			return nil, noDictionaryPageError(chunk.chunkRef)
		}
		// parquet-mr before 1.12 leaves dictionary_page_offset unset and points data_page_offset at the
		// chunk's first page, so a dictionary page is looked for only there.
		offset = meta.GetDataPageOffset()
	}
	_, chunkEnd, err := indexedChunkRange(meta)
	if err != nil {
		return nil, chunk.chunkError(err)
	}
	if offset >= chunkEnd {
		return nil, chunk.chunkError(fmt.Errorf("dictionary page offset %d extends past column chunk end %d", offset, chunkEnd))
	}

	se := pr.dictionaryElement(meta, colIndex)
	values, err := chunk.readDictionary(ctx, offset, chunkEnd, se, pr.pageReadOptions(ctx, chunk.decryptor))
	if errors.Is(err, errNotDictionaryPage) && !hasOffset {
		return nil, noDictionaryPageError(chunk.chunkRef)
	}
	if err != nil {
		return nil, chunk.pageError(offset, err)
	}
	if values, err = pr.inspectionValues(values, se); err != nil {
		return nil, &perr.TextError{Column: chunk.chunkRef.column, Err: err}
	}
	return values, nil
}

// dictionaryElement returns the schema element that a chunk's dictionary values have; only byte arrays depend on the file's schema.
func (pr *ParquetReader) dictionaryElement(meta *format.ColumnMetaData, colIndex int) *format.SchemaElement {
	physicalType := meta.GetType()
	if physicalType == format.Type_BYTE_ARRAY || physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		if leaf := fileLeaf(pr.Footer, colIndex); leaf != nil {
			return leaf
		}
	}
	return &format.SchemaElement{Type: &physicalType}
}

// errNotDictionaryPage reports a page of another type where a dictionary page was looked for.
var errNotDictionaryPage = errors.New("expected dictionary page")

// readDictionary reads the values of the dictionary page at offset.
func (c *inspectedChunk) readDictionary(ctx context.Context, offset, chunkEnd int64, se *format.SchemaElement, opt *layout.PageReadOptions) ([]any, error) {
	pageHeader, headerSize, err := readPageHeaderBounded(ctx, c.file, offset, chunkEnd-offset, c.decryptor, c.maxPageSize)
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}
	if pageHeader.Type != format.PageType_DICTIONARY_PAGE {
		return nil, fmt.Errorf("%w but got %v", errNotDictionaryPage, pageHeader.Type)
	}
	data, err := readPageBody(c.file, offset+headerSize, pageHeader, c.column.MetaData.GetCodec(), *opt)
	if err != nil {
		return nil, fmt.Errorf("read page data: %w", err)
	}
	physicalType := c.column.MetaData.GetType()
	var width int32
	if physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		width = se.GetTypeLength()
	}
	values, err := decodeDictionaryPage(data, pageHeader, physicalType, width)
	if err != nil {
		return nil, fmt.Errorf("decode dictionary page: %w", err)
	}
	return values, nil
}

// noDictionaryPageError is not a format error: a chunk need not have a dictionary.
func noDictionaryPageError(chunk chunkRef) error {
	return fmt.Errorf("%s does not have a dictionary page", perr.ChunkName(chunk.column, chunk.rowGroup))
}

// pageInspectionDecryptor returns a PageDecryptor for an encrypted column, nil for plaintext,
// using rowGroupOrdinal when the row group has no ordinal.
func (pr *ParquetReader) pageInspectionDecryptor(ctx context.Context, rg *format.RowGroup, column *format.ColumnChunk, rowGroupOrdinal, columnOrdinal int16) (*layout.PageDecryptor, error) {
	if hiddenChunk(column) {
		return nil, pr.hiddenChunkError(ctx, column)
	}
	if column == nil || column.GetCryptoMetadata() == nil {
		return nil, nil
	}
	algorithm := pr.encryptionAlgorithm()
	if algorithm == nil {
		return nil, fmt.Errorf("encrypted column missing file encryption algorithm")
	}
	aadPrefix, aadFileUnique, err := pr.footerAADParts(algorithm)
	if err != nil {
		return nil, fmt.Errorf("footer AAD: %w", err)
	}
	key, err := pr.resolveColumnKey(ctx, column)
	if err != nil {
		return nil, fmt.Errorf("resolve column key: %w", err)
	}
	pageAlgorithm := layout.PageEncryptionAESGCM
	if algorithm.IsSetAES_GCM_CTR_V1() {
		pageAlgorithm = layout.PageEncryptionAESGCMCTR
	}
	if rg != nil && rg.IsSetOrdinal() {
		rowGroupOrdinal = rg.GetOrdinal()
	}
	return &layout.PageDecryptor{
		Algorithm:       pageAlgorithm,
		Key:             key,
		AADPrefix:       aadPrefix,
		AADFileUnique:   aadFileUnique,
		RowGroupOrdinal: rowGroupOrdinal,
		ColumnOrdinal:   columnOrdinal,
	}, nil
}
