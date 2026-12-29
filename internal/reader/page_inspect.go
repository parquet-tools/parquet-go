package reader

import (
	"context"
	"fmt"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/pio"
)

// GetAllPageHeaders returns metadata for all pages in a column chunk using ctx; an error comes with the pages that could be read.
func (pr *ParquetReader) GetAllPageHeaders(ctx context.Context, rgIndex, colIndex int) ([]PageHeaderInfo, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}

	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}
	rs, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	return readAllPageHeaders(ctx, rs, column, decryptor, pr.resolvedMaxPageSize())
}

// GetFirstDataPageHeader returns first-page metadata in a column chunk using ctx; an error comes with the page if it was read.
func (pr *ParquetReader) GetFirstDataPageHeader(ctx context.Context, rgIndex, colIndex int) (*PageHeaderInfo, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}

	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}
	rs, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, pr.fileSize)
	if err != nil {
		return nil, err
	}
	return readFirstDataPageHeader(ctx, rs, column, decryptor, pr.resolvedMaxPageSize())
}

// ReadDictionaryPageValues reads column dictionary values using ctx.
func (pr *ParquetReader) ReadDictionaryPageValues(ctx context.Context, rgIndex, colIndex int) ([]interface{}, error) {
	if err := pr.setContext(ctx); err != nil {
		return nil, err
	}
	if rgIndex < 0 || rgIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("invalid row group index: %d (valid range: 0-%d)", rgIndex, len(pr.Footer.RowGroups)-1)
	}
	rg := pr.Footer.RowGroups[rgIndex]
	if colIndex < 0 || colIndex >= len(rg.Columns) {
		return nil, fmt.Errorf("invalid column index: %d (valid range: 0-%d)", colIndex, len(rg.Columns)-1)
	}

	column := rg.Columns[colIndex]
	decryptor, err := pr.pageInspectionDecryptor(rg, column, int16(rgIndex), int16(colIndex))
	if err != nil {
		return nil, err
	}
	if column == nil || column.MetaData == nil {
		return nil, fmt.Errorf("column %d metadata is nil", colIndex)
	}

	hasOffset := column.MetaData.IsSetDictionaryPageOffset()
	offset := column.MetaData.GetDictionaryPageOffset()
	if !hasOffset {
		if column.MetaData.GetNumValues() == 0 && column.MetaData.GetTotalCompressedSize() == 0 {
			return nil, noDictionaryPageError(colIndex)
		}
		// parquet-mr before 1.12 leaves dictionary_page_offset unset and points data_page_offset at the
		// chunk's first page, so a dictionary page is looked for only there.
		offset = column.MetaData.GetDataPageOffset()
	}
	_, chunkEnd, err := indexedChunkRange(column.MetaData)
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}
	if offset >= chunkEnd {
		return nil, fmt.Errorf("read page header: dictionary page offset %d extends past column chunk end %d", offset, chunkEnd)
	}
	contextFile, err := pio.NewSectionReader(ctx, pr.readerAt(), 0, min(chunkEnd, pr.fileSize))
	if err != nil {
		return nil, err
	}
	pageHeader, headerSize, err := readPageHeaderBounded(ctx, contextFile, offset, chunkEnd-offset, decryptor, pr.resolvedMaxPageSize())
	if err != nil {
		return nil, fmt.Errorf("read page header: %w", err)
	}
	if pageHeader.Type != format.PageType_DICTIONARY_PAGE {
		if !hasOffset {
			return nil, noDictionaryPageError(colIndex)
		}
		return nil, fmt.Errorf("expected dictionary page but got %v", pageHeader.Type)
	}

	data, err := readPageBody(contextFile, offset+headerSize, pageHeader, column.MetaData.GetCodec(), *pr.pageReadOptions(ctx, decryptor))
	if err != nil {
		return nil, fmt.Errorf("read page data: %w", err)
	}

	physicalType := column.MetaData.GetType()
	se := &format.SchemaElement{Type: &physicalType}
	if physicalType == format.Type_BYTE_ARRAY || physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		if leaf := fileLeaf(pr.Footer, colIndex); leaf != nil {
			se = leaf
		}
	}
	var width int32
	if physicalType == format.Type_FIXED_LEN_BYTE_ARRAY {
		width = se.GetTypeLength()
	}
	values, err := decodeDictionaryPage(data, pageHeader, physicalType, width)
	if err != nil {
		return nil, fmt.Errorf("decode dictionary page: %w", err)
	}
	return pr.inspectionValues(values, se)
}

func noDictionaryPageError(colIndex int) error {
	return fmt.Errorf("column %d does not have a dictionary page", colIndex)
}

// pageInspectionDecryptor returns a PageDecryptor for an encrypted column, nil for plaintext,
// using rowGroupOrdinal when the row group has no ordinal.
func (pr *ParquetReader) pageInspectionDecryptor(rg *format.RowGroup, column *format.ColumnChunk, rowGroupOrdinal, columnOrdinal int16) (*layout.PageDecryptor, error) {
	if hiddenChunk(column) {
		return nil, pr.hiddenChunkError(column)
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
	key, err := pr.resolveColumnKey(column)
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
