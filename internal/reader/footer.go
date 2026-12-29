package reader

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/pio"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// RowGroupSortingColumns returns a copy of the sorting-column metadata for a
// row group. ColumnIdx is the zero-based leaf-column ordinal in that row group.
func (pr *ParquetReader) RowGroupSortingColumns(rowGroupIndex int) ([]*format.SortingColumn, error) {
	if pr == nil || pr.Footer == nil {
		return nil, fmt.Errorf("reader footer is unavailable")
	}
	if rowGroupIndex < 0 || rowGroupIndex >= len(pr.Footer.RowGroups) {
		return nil, fmt.Errorf("row group index %d out of range [0, %d)", rowGroupIndex, len(pr.Footer.RowGroups))
	}
	rowGroup := pr.Footer.RowGroups[rowGroupIndex]
	if rowGroup == nil {
		return nil, fmt.Errorf("row group %d is nil", rowGroupIndex)
	}
	if rowGroup.SortingColumns == nil {
		return nil, nil
	}
	columns := make([]*format.SortingColumn, len(rowGroup.SortingColumns))
	for i, column := range rowGroup.SortingColumns {
		if column == nil {
			continue
		}
		clonedColumn := *column
		columns[i] = &clonedColumn
	}
	return columns, nil
}

// GetFooterSize returns the footer size using ctx.
func (pr *ParquetReader) GetFooterSize(ctx context.Context) (uint32, error) {
	if err := pr.setContext(ctx); err != nil {
		return 0, err
	}
	if pr.readerAt() == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if pr.fileSize < 8 {
		return 0, footerError(fmt.Errorf("file too short for a footer: %d bytes", pr.fileSize))
	}

	buf := make([]byte, 4)
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), buf, pr.fileSize-8); err != nil {
		return 0, footerError(fmt.Errorf("read footer size: %w", err))
	}
	return binary.LittleEndian.Uint32(buf), nil
}

func (pr *ParquetReader) getFooterTail() (uint32, string, error) {
	if pr.readerAt() == nil {
		return 0, "", perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if pr.fileSize < 8 {
		return 0, "", fmt.Errorf("file too short for a footer: %d bytes", pr.fileSize)
	}
	if pr.coalesced != nil {
		if err := pr.coalesced.PrefetchTail(pr.context()); err != nil {
			return 0, "", fmt.Errorf("prefetch footer tail: %w", err)
		}
	}

	buf := make([]byte, 8)
	tailOffset := pr.fileSize - 8
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), buf, tailOffset); err != nil {
		return 0, "", fmt.Errorf("read footer tail: %w", err)
	}
	size := binary.LittleEndian.Uint32(buf[:4])
	available := tailOffset - int64(len(common.MagicBytes))
	if available <= 0 {
		return 0, "", fmt.Errorf("file too short for a footer: %d bytes", pr.fileSize)
	}
	if int64(size) > available {
		return 0, "", fmt.Errorf("footer length %d exceeds the %d bytes available in the file", size, available)
	}
	// A footer past MaxInt32 bytes cannot be allocated on 32-bit platforms.
	if size > math.MaxInt32 {
		return 0, "", fmt.Errorf("footer length %d exceeds the %d-byte limit", size, math.MaxInt32)
	}
	return size, string(buf[4:]), nil
}

// ReadFooter reads and publishes the file footer once using ctx.
func (pr *ParquetReader) ReadFooter(ctx context.Context) error {
	if err := pr.setContext(ctx); err != nil {
		return err
	}
	pr.footerMu.Lock()
	defer pr.footerMu.Unlock()

	if pr.footerLoaded {
		return nil
	}
	if err := pr.loadFooter(); err != nil {
		// Only a footer that passes every check is published.
		pr.Footer, pr.FileCrypto = nil, nil
		return footerError(fmt.Errorf("read footer: %w", err))
	}
	pr.footerLoaded = true
	return nil
}

func (pr *ParquetReader) loadFooter() error {
	size, magic, err := pr.getFooterTail()
	if err != nil {
		return fmt.Errorf("get footer tail: %w", err)
	}
	switch magic {
	case common.MagicBytesEncrypted:
		if err := pr.readEncryptedFooter(size); err != nil {
			return fmt.Errorf("read encrypted footer: %w", err)
		}
	case common.MagicBytes:
		if err := pr.readPlainFooter(size); err != nil {
			return fmt.Errorf("read plain footer: %w", err)
		}
		if pr.requireEncryption && !pr.Footer.IsSetEncryptionAlgorithm() {
			return perr.Errorf(perr.ErrDecryption, "file is not encrypted but encryption is required")
		}
	default:
		return fmt.Errorf("invalid footer magic %q", magic)
	}
	fileSchema, err := newFileSchemaHandler(pr.Footer)
	if err != nil {
		// The schema builder also checks the schemas callers ask for, so its errors would match ErrSchemaMismatch.
		return fmt.Errorf("validate footer schema: %v", err)
	}
	// Ambiguous keys are rejected here, before they decrypt column metadata.
	if err := pr.resolveColumnKeyPaths(fileSchema); err != nil {
		return err
	}
	if err := pr.decryptEncryptedColumnMetadata(fileSchema); err != nil {
		return fmt.Errorf("decrypt column metadata: %w", err)
	}
	if err := validateRowCounts(pr.Footer, fileSchema); err != nil {
		return err
	}
	pr.fileSchemaOnce.Do(func() { pr.fileSchema = fileSchema })
	return nil
}

func validateRowCounts(footer *format.FileMetaData, fileSchema *schema.SchemaHandler) error {
	if footer.NumRows < 0 {
		return fmt.Errorf("file num_rows %d is negative", footer.NumRows)
	}
	for i, rowGroup := range footer.RowGroups {
		if rowGroup == nil {
			continue
		}
		if rowGroup.NumRows < 0 {
			return fmt.Errorf("row group %d: num_rows %d is negative", i, rowGroup.NumRows)
		}
		for j, col := range rowGroup.Columns {
			if col == nil || col.MetaData == nil {
				continue
			}
			if err := validateChunkCounts(rowGroup.NumRows, col.MetaData); err != nil {
				return fmt.Errorf("%s: %w", perr.ChunkName(fileColumnPath(fileSchema, rowGroup.Columns, j), int32(i)), err)
			}
		}
	}
	return nil
}

func validateChunkCounts(rows int64, md *format.ColumnMetaData) error {
	if md.NumValues < 0 {
		return fmt.Errorf("num_values %d is negative", md.NumValues)
	}
	if rows > 0 && md.NumValues == 0 {
		return fmt.Errorf("num_values is 0 for %d rows", rows)
	}
	size := md.GetTotalCompressedSize()
	if size <= 0 {
		return nil
	}
	// TotalCompressedSize covers both the dictionary and data pages, so measure from the earliest page offset.
	start := md.GetDataPageOffset()
	if md.IsSetDictionaryPageOffset() && md.GetDictionaryPageOffset() < start {
		start = md.GetDictionaryPageOffset()
	}
	if start >= 0 && start > math.MaxInt64-size {
		return fmt.Errorf("chunk range overflows int64: offset=%d size=%d", start, size)
	}
	return nil
}

func (pr *ParquetReader) readPlainFooter(size uint32) error {
	footerOff := pr.fileSize - 8 - int64(size)
	section := make([]byte, size)
	if _, err := pio.ReadFullAt(pr.context(), pr.readerAt(), section, footerOff); err != nil {
		return fmt.Errorf("read footer: %w", err)
	}
	pf := thrift.NewTCompactProtocolFactoryConf(&thrift.TConfiguration{})
	bufferReader := thrift.NewTBufferedTransport(thrift.NewStreamTransportR(bytes.NewReader(section)), max(1, len(section)))
	protocol := pf.GetProtocol(bufferReader)
	if err := pr.decodeFooter(protocol); err != nil {
		return err
	}

	if pr.Footer.IsSetEncryptionAlgorithm() {
		if err := pr.verifyPlaintextFooter(section); err != nil {
			return fmt.Errorf("verify plaintext footer: %w", err)
		}
	}
	return nil
}

func (pr *ParquetReader) decodeFooter(protocol thrift.TProtocol) error {
	pr.Footer = format.NewFileMetaData()
	if err := pr.Footer.Read(pr.context(), protocol); err != nil {
		return fmt.Errorf("decode file metadata: %w", err)
	}
	return nil
}
