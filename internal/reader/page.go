package reader

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// pageHeaderReadBuffer covers a typical plaintext Thrift page header in one read.
const pageHeaderReadBuffer = 1024

// PageHeaderInfo contains metadata about a page extracted from its header
type PageHeaderInfo struct {
	Index            int64
	Offset           int64
	PageType         format.PageType
	CompressedSize   int32
	UncompressedSize int32
	NumValues        int32
	Encoding         format.Encoding
	DefLevelEncoding format.Encoding
	RepLevelEncoding format.Encoding
	HasStatistics    bool
	Statistics       *format.Statistics
	HasCRC           bool
	CRC              int32
	// For dictionary pages
	IsSorted *bool
	// For data page v2
	NumNulls      int32
	NumRows       int32
	IsCompressed  *bool
	DefLevelBytes int32
	RepLevelBytes int32
}

// positionTracker wraps a reader and tracks read position for Thrift reading
type positionTracker struct {
	r       io.Reader
	pos     int64
	readErr error // what stopped a read, other than the end of r
}

func (p *positionTracker) Read(buf []byte) (n int, err error) {
	n, err = p.r.Read(buf)
	p.pos += int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		p.readErr = err
	}
	return n, err
}

// decodeError tags err with the failed read behind it, if any, which Thrift drops.
func (p *positionTracker) decodeError(err error) error {
	if p.readErr != nil {
		return perr.Wrap(p.readErr, err)
	}
	return err
}

func (p *positionTracker) Write(buf []byte) (int, error) {
	return 0, fmt.Errorf("write not supported")
}

func (p *positionTracker) Close() error {
	if c, ok := p.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (p *positionTracker) Flush(ctx context.Context) error {
	return nil
}

func (p *positionTracker) RemainingBytes() uint64 {
	return ^uint64(0) // Unknown
}

func (p *positionTracker) IsOpen() bool {
	return true
}

func (p *positionTracker) Open() error {
	return nil
}

// readPageHeaderBounded reads a page header at offset, capping reads to maxRead bytes when non-negative;
// a header that decodes is returned even when the seek past it fails.
func readPageHeaderBounded(ctx context.Context, pFile io.ReadSeeker, offset, maxRead int64, decryptor *layout.PageDecryptor, maxPageSize int64) (*format.PageHeader, int64, error) {
	if _, err := pFile.Seek(offset, io.SeekStart); err != nil {
		return nil, 0, fmt.Errorf("seek to page: %w", err)
	}
	var r io.Reader = pFile
	if maxRead >= 0 {
		r = io.LimitReader(pFile, maxRead)
	}

	if decryptor == nil {
		// Buffer reads so compact Thrift decoding does not issue one Read per byte.
		bufSize := pageHeaderReadBuffer
		if maxRead >= 0 && maxRead < int64(bufSize) {
			bufSize = int(maxRead)
		}
		br := bufio.NewReaderSize(r, bufSize)
		trackingTransport := &positionTracker{r: br, pos: offset}
		proto := thrift.NewTCompactProtocolConf(trackingTransport, nil)

		pageHeader := format.NewPageHeader()
		if err := pageHeader.Read(ctx, proto); err != nil {
			return nil, 0, trackingTransport.decodeError(fmt.Errorf("decode page header: %w", err))
		}

		headerSize := trackingTransport.pos - offset
		if _, err := pFile.Seek(trackingTransport.pos, io.SeekStart); err != nil {
			return pageHeader, 0, fmt.Errorf("seek after header: %w", err)
		}
		return pageHeader, headerSize, nil
	}

	moduleLimit := maxPageSize
	if maxRead >= 0 {
		if maxRead <= 4 {
			return nil, 0, fmt.Errorf("encrypted page header extends past column chunk end")
		}
		chunkBodyLimit := maxRead - 4
		if moduleLimit <= 0 || chunkBodyLimit < moduleLimit {
			moduleLimit = chunkBodyLimit
		}
	}
	module, err := encryption.ReadModule(r, moduleLimit)
	if err != nil {
		if sizeErr := (*encryption.ModuleSizeError)(nil); errors.As(err, &sizeErr) {
			if maxPageSize > 0 && sizeErr.Size > maxPageSize {
				return nil, 0, fmt.Errorf("read encrypted page header module: %w", layout.PageSizeError(sizeErr.Size, maxPageSize))
			}
			if maxRead >= 0 && sizeErr.Size > maxRead-4 {
				return nil, 0, fmt.Errorf("encrypted page header extends past column chunk end")
			}
			return nil, 0, fmt.Errorf("read encrypted page header module: %w", layout.PageSizeError(sizeErr.Size, sizeErr.Limit))
		}
		return nil, 0, fmt.Errorf("read encrypted page header module: %w", err)
	}
	pageHeader, err := layout.DecryptPageHeader(ctx, module, decryptor)
	if err != nil {
		return nil, 0, fmt.Errorf("decrypt page header: %w", err)
	}
	headerSize := int64(4 + len(module))
	return pageHeader, headerSize, nil
}

// pageBodyDiskSize returns a page body's size on disk, the compressed size or an encrypted module
// with its 4-byte prefix, leaving the reader just past the body.
func pageBodyDiskSize(r io.Reader, pageHeader *format.PageHeader, decryptor *layout.PageDecryptor, maxPageSize int64) (int64, error) {
	if decryptor == nil {
		// The body is skipped, not read, so only a negative size matters here.
		return int64(pageHeader.CompressedPageSize), layout.CheckPageSize(pageHeader, math.MaxInt64)
	}
	var lengthBuf [4]byte
	if _, err := io.ReadFull(r, lengthBuf[:]); err != nil {
		return 0, fmt.Errorf("read encrypted page body length: %w", err)
	}
	bodyLen := int64(binary.LittleEndian.Uint32(lengthBuf[:]))
	if bodyLen < 0 || bodyLen > maxPageSize {
		return 0, layout.PageSizeError(bodyLen, maxPageSize)
	}
	return 4 + bodyLen, nil
}

// ExtractPageHeaderInfo converts a parquet.PageHeader to PageHeaderInfo
func ExtractPageHeaderInfo(pageHeader *format.PageHeader, offset int64, index int) PageHeaderInfo {
	info := PageHeaderInfo{
		Index:            int64(index),
		Offset:           offset,
		PageType:         pageHeader.Type,
		CompressedSize:   pageHeader.CompressedPageSize,
		UncompressedSize: pageHeader.UncompressedPageSize,
		HasCRC:           pageHeader.IsSetCrc(),
	}

	if pageHeader.Crc != nil {
		info.CRC = *pageHeader.Crc
	}

	switch pageHeader.Type {
	case format.PageType_DATA_PAGE:
		if dph := pageHeader.DataPageHeader; dph != nil {
			info.NumValues = dph.NumValues
			info.Encoding = dph.Encoding
			info.DefLevelEncoding = dph.DefinitionLevelEncoding
			info.RepLevelEncoding = dph.RepetitionLevelEncoding
			info.HasStatistics = dph.IsSetStatistics()
			if info.HasStatistics {
				info.Statistics = dph.Statistics
			}
		}

	case format.PageType_DATA_PAGE_V2:
		if dph2 := pageHeader.DataPageHeaderV2; dph2 != nil {
			info.NumValues = dph2.NumValues
			info.NumNulls = dph2.NumNulls
			info.NumRows = dph2.NumRows
			info.Encoding = dph2.Encoding
			info.DefLevelBytes = dph2.DefinitionLevelsByteLength
			info.RepLevelBytes = dph2.RepetitionLevelsByteLength
			isCompressed := dph2.IsCompressed
			info.IsCompressed = &isCompressed
			info.HasStatistics = dph2.IsSetStatistics()
			if info.HasStatistics {
				info.Statistics = dph2.Statistics
			}
		}

	case format.PageType_DICTIONARY_PAGE:
		if dictHeader := pageHeader.DictionaryPageHeader; dictHeader != nil {
			info.NumValues = dictHeader.NumValues
			info.Encoding = dictHeader.Encoding
			info.IsSorted = dictHeader.IsSorted
		}

	case format.PageType_INDEX_PAGE:
		info.NumValues = 0 // Index pages don't have values
	}

	return info
}

// checkPageValues returns the values a data page adds to its chunk, 0 for a page whose count is
// missing, negative or over the remaining values, which it reports.
func checkPageValues(pageHeader *format.PageHeader, chunkValues, remaining int64) (int64, error) {
	var numValues int32
	switch pageHeader.Type {
	case format.PageType_DATA_PAGE:
		if pageHeader.DataPageHeader == nil {
			return 0, fmt.Errorf("data page missing DataPageHeader")
		}
		numValues = pageHeader.DataPageHeader.NumValues
	case format.PageType_DATA_PAGE_V2:
		if pageHeader.DataPageHeaderV2 == nil {
			return 0, fmt.Errorf("data page v2 missing DataPageHeaderV2")
		}
		numValues = pageHeader.DataPageHeaderV2.NumValues
	case format.PageType_DICTIONARY_PAGE:
		if pageHeader.DictionaryPageHeader == nil {
			return 0, fmt.Errorf("dictionary page missing DictionaryPageHeader")
		}
		numValues = pageHeader.DictionaryPageHeader.NumValues
	}
	if numValues < 0 {
		return 0, fmt.Errorf("negative page value count %d", numValues)
	}
	if pageHeader.Type == format.PageType_DICTIONARY_PAGE {
		return 0, nil
	}
	if int64(numValues) > remaining {
		return 0, fmt.Errorf("page has %d values, column chunk has %d of %d left", numValues, remaining, chunkValues)
	}
	return int64(numValues), nil
}

// readChunkPageHeader reads one page header within [offset, chunkEnd) and finds the next page's offset;
// a header that decodes is returned even when the next offset cannot be found.
func readChunkPageHeader(ctx context.Context, pFile io.ReadSeeker, offset, chunkEnd int64, decryptor *layout.PageDecryptor, maxPageSize int64) (*format.PageHeader, int64, error) {
	remaining := chunkEnd - offset
	pageHeader, headerSize, err := readPageHeaderBounded(ctx, pFile, offset, remaining, decryptor, maxPageSize)
	if err != nil {
		return pageHeader, 0, fmt.Errorf("read page header: %w", err)
	}
	bodyRemaining := remaining - headerSize
	bodySize, err := pageBodyDiskSize(io.LimitReader(pFile, bodyRemaining), pageHeader, decryptor, maxPageSize)
	if err != nil {
		return pageHeader, 0, fmt.Errorf("read page body size: %w", err)
	}
	// Compare by subtraction before adding so offsets near math.MaxInt64 cannot wrap.
	if bodySize > bodyRemaining {
		return pageHeader, 0, fmt.Errorf("page extends past column chunk end %d", chunkEnd)
	}
	// Each page must advance the read offset; a non-positive step indicates a
	// corrupt header and would otherwise loop forever re-reading the same bytes.
	if headerSize+bodySize <= 0 {
		return pageHeader, 0, fmt.Errorf("non-advancing page (header=%d, body=%d)", headerSize, bodySize)
	}
	return pageHeader, offset + headerSize + bodySize, nil
}

// joinPageErrors combines a chunk's first bad value count, which does not stop a walk, with any error that did.
func joinPageErrors(countErr, err error) error {
	switch {
	case countErr == nil:
		return err
	case err == nil:
		return countErr
	default:
		return fmt.Errorf("%w; %w", countErr, err)
	}
}

// inspectedChunk is a column chunk whose pages are read one by one, without decoding rows.
type inspectedChunk struct {
	chunkRef
	column      *format.ColumnChunk
	file        io.ReadSeeker
	decryptor   *layout.PageDecryptor // nil for a plaintext chunk
	maxPageSize int64
}

// pageRange returns the chunk's metadata and byte range.
func (c *inspectedChunk) pageRange() (meta *format.ColumnMetaData, offset, end int64, err error) {
	if meta = c.column.GetMetaData(); meta == nil {
		return nil, 0, 0, c.chunkError(errNoChunkMetadata)
	}
	if meta.NumValues < 0 {
		return nil, 0, 0, c.chunkError(fmt.Errorf("negative column chunk value count %d", meta.NumValues))
	}
	offset, end, err = indexedChunkRange(meta)
	return meta, offset, end, c.chunkError(err)
}

// readPageHeaders reads the chunk's page headers. The decryptor's page ordinal advances per data page so each AAD matches.
// An error comes with the pages that could be read.
func (c *inspectedChunk) readPageHeaders(ctx context.Context) ([]PageHeaderInfo, error) {
	if c.column.GetMetaData() != nil && c.column.MetaData.NumValues == 0 {
		return nil, nil
	}
	meta, offset, chunkEnd, err := c.pageRange()
	if err != nil {
		return nil, err
	}

	var pages []PageHeaderInfo
	var countErr error
	remaining := meta.NumValues
	// A bad count means the counts no longer say where the pages stop, so the chunk's end does.
	for offset < chunkEnd && (remaining > 0 || countErr != nil) {
		pageHeader, nextOffset, err := readChunkPageHeader(ctx, c.file, offset, chunkEnd, c.decryptor, c.maxPageSize)
		if pageHeader != nil {
			pages = append(pages, ExtractPageHeaderInfo(pageHeader, offset, len(pages)))
			numValues, valuesErr := checkPageValues(pageHeader, meta.NumValues, remaining)
			if countErr == nil {
				countErr = c.pageError(offset, valuesErr)
			}
			remaining -= numValues
		}
		if err != nil {
			return pages, joinPageErrors(countErr, c.pageError(offset, err))
		}
		offset = nextOffset
		advancePageOrdinal(c.decryptor, pageHeader)
	}
	if countErr == nil && remaining > 0 {
		return pages, c.chunkError(fmt.Errorf("pages end at offset %d with %d of %d values missing", offset, remaining, meta.NumValues))
	}
	return pages, countErr
}

// readFirstDataPageHeader reads headers up to the first data page; the dictionary takes ordinal 0, so none advances before it.
// An error comes with the page if it was read.
func (c *inspectedChunk) readFirstDataPageHeader(ctx context.Context) (*PageHeaderInfo, error) {
	meta, offset, chunkEnd, err := c.pageRange()
	if err != nil {
		return nil, err
	}

	var countErr error
	// Read page headers sequentially until we find the first data page; pageIndex counts the pages walked, as GetAllPageHeaders numbers them.
	for pageIndex := 0; offset < chunkEnd; pageIndex++ {
		pageHeader, nextOffset, err := readChunkPageHeader(ctx, c.file, offset, chunkEnd, c.decryptor, c.maxPageSize)
		err = c.pageError(offset, err)
		if pageHeader == nil {
			return nil, joinPageErrors(countErr, err)
		}
		if _, valuesErr := checkPageValues(pageHeader, meta.NumValues, meta.NumValues); countErr == nil {
			countErr = c.pageError(offset, valuesErr)
		}
		switch pageHeader.Type {
		case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
			headerInfo := ExtractPageHeaderInfo(pageHeader, offset, pageIndex)
			return &headerInfo, joinPageErrors(countErr, err)
		}
		if err != nil {
			return nil, joinPageErrors(countErr, err)
		}
		offset = nextOffset
	}
	return nil, joinPageErrors(countErr, c.chunkError(fmt.Errorf("no data page found before column chunk end %d", chunkEnd)))
}

// advancePageOrdinal advances the decryptor's page ordinal after a data page, as the writer does
// for each AAD; other pages leave it.
func advancePageOrdinal(decryptor *layout.PageDecryptor, pageHeader *format.PageHeader) {
	if decryptor == nil {
		return
	}
	if pageHeader.GetType() == format.PageType_DATA_PAGE || pageHeader.GetType() == format.PageType_DATA_PAGE_V2 {
		decryptor.PageOrdinal++
	}
}
