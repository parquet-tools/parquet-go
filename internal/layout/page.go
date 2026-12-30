package layout

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/compress"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

// DefaultMaxPageSize is the default page size limit, 256 MB, against files that declare huge pages
// to exhaust memory.
const DefaultMaxPageSize = 256 * 1024 * 1024

// NoSizeLimit disables a page read size limit in PageReadOptions; it is unsafe for untrusted files.
const NoSizeLimit = compress.NoSizeLimit

// ErrChecksum marks a page that does not match its CRC, or has none where the reader requires one.
var ErrChecksum = errors.New("page checksum mismatch")

// PageSizeError reports a page over the stored size limit and names the option that sets it.
func PageSizeError(size, limit int64) error {
	return perr.Errorf(perr.ErrExternal, "page size %d exceeds limit %d (see reader.WithMaxPageSize)", size, limit)
}

// CheckPageSize rejects a page whose stored size is negative or over limit.
func CheckPageSize(pageHeader *format.PageHeader, limit int64) error {
	size := int64(pageHeader.GetCompressedPageSize())
	if size < 0 {
		return fmt.Errorf("negative compressed page size %d", size)
	}
	if size > limit {
		return PageSizeError(size, limit)
	}
	return nil
}

// ReadPageModule reads an encrypted page module, reporting an oversized one with PageSizeError.
func ReadPageModule(r io.Reader, maxPageSize int64) ([]byte, error) {
	module, err := encryption.ReadModule(r, maxPageSize)
	if sizeErr := (*encryption.ModuleSizeError)(nil); errors.As(err, &sizeErr) {
		return nil, PageSizeError(sizeErr.Size, sizeErr.Limit)
	}
	return module, err
}

// CheckPageCRC checks pageHeader's CRC over the stored bytes of the page body.
func CheckPageCRC(pageHeader *format.PageHeader, mode common.CRCMode, stored ...[]byte) error {
	return checkPageCRCSum(pageHeader, mode, func() uint32 { return common.ComputePageCRC(stored...) })
}

func checkPageCRCSum(pageHeader *format.PageHeader, mode common.CRCMode, sum func() uint32) error {
	if err := common.ValidatePageCRCSum(pageHeader.IsSetCrc(), pageHeader.GetCrc(), mode, sum); err != nil {
		return perr.Errorf(ErrChecksum, "CRC validation failed: %w", err)
	}
	return nil
}

// skipPageBody discards an unencrypted page's stored bytes, checking their CRC. It never holds them, so no size limit applies.
func skipPageBody(r io.Reader, pageHeader *format.PageHeader, mode common.CRCMode) error {
	if err := CheckPageSize(pageHeader, math.MaxInt64); err != nil {
		return err
	}
	body := io.Discard
	var sum func() uint32 // stays nil when there is no CRC to check, and is then never called
	if mode != common.CRCIgnore && pageHeader.IsSetCrc() {
		hash := crc32.NewIEEE()
		body, sum = hash, hash.Sum32
	}
	if _, err := io.CopyN(body, r, int64(pageHeader.GetCompressedPageSize())); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("read page body: %w", err)
	}
	return checkPageCRCSum(pageHeader, mode, sum)
}

// Validate rejects size limits other than a positive value, 0 (default) or NoSizeLimit.
func (opts *PageReadOptions) Validate() error {
	if opts == nil {
		return nil
	}
	for _, limit := range []struct {
		name string
		size int64
	}{{"MaxPageSize", opts.MaxPageSize}, {"MaxDecodedBatchBytes", opts.MaxDecodedBatchBytes}} {
		if limit.size < NoSizeLimit {
			return perr.Errorf(perr.ErrInvalidOption, "%s: value must be positive, 0 or -1, got %d", limit.name, limit.size)
		}
	}
	return nil
}

// ResolveSizeLimit maps NoSizeLimit to math.MaxInt64 and any other non-positive limit to fallback.
func ResolveSizeLimit(limit, fallback int64) int64 {
	switch {
	case limit == NoSizeLimit:
		return math.MaxInt64
	case limit <= 0:
		return fallback
	}
	return limit
}

// resolveCompressor returns c if non-nil, otherwise returns the DefaultCompressor.
func resolveCompressor(c *compress.Compressor) *compress.Compressor {
	if c != nil {
		return c
	}
	return compress.DefaultCompressor()
}

// Page is used to store the page data
type Page struct {
	// Header of a page
	Header *format.PageHeader
	// Table to store values
	DataTable *Table
	// Compressed data of the page, which is written in parquet file
	RawData []byte
	// Compress type: gzip/snappy/zstd/none
	CompressType format.CompressionCodec
	// Schema
	Schema *format.SchemaElement
	// Path names the column by file names below the root.
	Path []string
	// index is the schema element of the column a read page decodes.
	index int32
	// Maximum of the values
	MaxVal any
	// Minimum of the values
	MinVal any
	// NullCount
	NullCount *int64
	// Tag info
	Info *schema.Tag

	PageSize int32

	// GeospatialBounds is a GEOMETRY page's bounds, nil for GEOGRAPHY. The chunk merges them per
	// axis, as a page can hold X ordinates and no Y.
	GeospatialBounds *types.BoundingBoxCalculator
	GeospatialTypes  []int32
	// GeospatialBoundsUnknown marks a page without a box because a value was unreadable, not
	// empty, so the chunk withholds its box too.
	GeospatialBoundsUnknown bool
	// GeospatialTypesUnknown marks a page holding a value whose geometry type could not
	// be read, so the types it does list are not all the types it holds.
	GeospatialTypesUnknown bool

	// Level histograms for ColumnIndex (computed during page creation).
	// Each has size maxLevel+1; nil if maxLevel == 0.
	DefinitionLevelHistogram []int64
	RepetitionLevelHistogram []int64

	// NumRows counts the page's rows for the offset index, kept past DataTable's release. Pages are
	// row-aligned, so a non-empty page has at least one.
	NumRows int64

	// UnencodedByteArrayDataBytes sums BYTE_ARRAY value sizes without prefixes for SizeStatistics; nil
	// for other types and for unmeasured pages, which withholds the chunk's total.
	UnencodedByteArrayDataBytes *int64

	// dictionaryIndices and encoded level buffers are retained until row-group finalization.
	dictionaryIndices []int32
	dictDefLevelBuf   []byte
	dictRepLevelBuf   []byte
	dictNumValues     int

	// compressor is the reader's compressor for later decompression of the page, or nil for
	// DefaultCompressor.
	compressor  *compress.Compressor
	decoder     *pageDecoder
	chunkValues int64
	// maxDecodedBatchBytes is the unresolved PageReadOptions.MaxDecodedBatchBytes.
	maxDecodedBatchBytes int64
}

// Create a new page
func NewPage() *Page {
	page := new(Page)
	page.DataTable = nil
	page.Header = format.NewPageHeader()
	page.Info = &schema.Tag{}
	page.PageSize = common.DefaultPageSize
	return page
}

// Create a new dict page
func NewDictPage() *Page {
	page := NewPage()
	page.Header.DictionaryPageHeader = format.NewDictionaryPageHeader()
	page.PageSize = common.DefaultPageSize
	return page
}

// Create a new data page
func NewDataPage() *Page {
	page := NewPage()
	page.Header.DataPageHeader = format.NewDataPageHeader()
	page.PageSize = common.DefaultPageSize
	return page
}
