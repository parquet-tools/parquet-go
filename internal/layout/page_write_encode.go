package layout

import (
	"fmt"
	"math/bits"
	"slices"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/compress"
	"github.com/parquet-tools/parquet-go/internal/encoding"
)

// Encoding values
func (page *Page) EncodingValues(valuesBuf []any) ([]byte, error) {
	if err := checkFixedLenByteArrayWidths(page.Schema, valuesBuf); err != nil {
		return nil, err
	}
	encodingMethod := format.Encoding_PLAIN
	if page.Info.Encoding != 0 {
		encodingMethod = page.Info.Encoding
	}
	switch encodingMethod {
	case format.Encoding_RLE:
		// RLE bit width is fixed by physical type; Info.Length applies only to FIXED_LEN_BYTE_ARRAY.
		var bitWidth int32
		switch *page.Schema.Type {
		case format.Type_BOOLEAN:
			bitWidth = 1
		case format.Type_INT32:
			bitWidth = 32
		case format.Type_INT64:
			bitWidth = 64
		default:
			return nil, fmt.Errorf("RLE encoding is not supported for %v", *page.Schema.Type)
		}
		return encoding.WriteRLEBitPackedHybrid(valuesBuf, bitWidth, *page.Schema.Type)
	case format.Encoding_DELTA_BINARY_PACKED:
		// DELTA_BINARY_PACKED: INT32, INT64 only
		if *page.Schema.Type != format.Type_INT32 && *page.Schema.Type != format.Type_INT64 {
			return nil, fmt.Errorf("DELTA_BINARY_PACKED encoding is only supported for INT32 and INT64, not %v", *page.Schema.Type)
		}
		return encoding.WriteDelta(valuesBuf)
	case format.Encoding_DELTA_BYTE_ARRAY:
		// DELTA_BYTE_ARRAY: BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY only
		if *page.Schema.Type != format.Type_BYTE_ARRAY && *page.Schema.Type != format.Type_FIXED_LEN_BYTE_ARRAY {
			return nil, fmt.Errorf("DELTA_BYTE_ARRAY encoding is only supported for BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY, not %v", *page.Schema.Type)
		}
		return encoding.WriteDeltaByteArray(valuesBuf)
	case format.Encoding_DELTA_LENGTH_BYTE_ARRAY:
		// DELTA_LENGTH_BYTE_ARRAY: BYTE_ARRAY only
		if *page.Schema.Type != format.Type_BYTE_ARRAY {
			return nil, fmt.Errorf("DELTA_LENGTH_BYTE_ARRAY encoding is only supported for BYTE_ARRAY, not %v", *page.Schema.Type)
		}
		return encoding.WriteDeltaLengthByteArray(valuesBuf)
	case format.Encoding_BYTE_STREAM_SPLIT:
		// BYTE_STREAM_SPLIT: FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY only
		switch *page.Schema.Type {
		case format.Type_FLOAT, format.Type_DOUBLE, format.Type_INT32, format.Type_INT64, format.Type_FIXED_LEN_BYTE_ARRAY:
			// valid
		default:
			return nil, fmt.Errorf("BYTE_STREAM_SPLIT encoding is only supported for FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY, not %v", *page.Schema.Type)
		}
		return encoding.WriteByteStreamSplit(valuesBuf), nil
	default:
		return encoding.WritePlain(valuesBuf, *page.Schema.Type)
	}
}

// computeLevelHistograms keeps the row count, level histograms and byte-array size for the indexes.
func (page *Page) computeLevelHistograms(slice pageSlice) {
	if slice.buf == nil {
		return
	}
	ln := slice.len()
	maxDL := slice.buf.MaxDefinitionLevel
	maxRL := slice.buf.MaxRepetitionLevel

	if maxRL == 0 {
		page.NumRows = int64(ln)
	} else {
		page.RepetitionLevelHistogram = make([]int64, maxRL+1)
		var rows int64
		_ = slice.forEachChunk(func(_ int, _ []any, _, rls []int32) error {
			for _, rl := range rls {
				if rl == 0 {
					rows++
				}
				page.RepetitionLevelHistogram[rl]++
			}
			return nil
		})
		page.NumRows = rows
	}

	if maxDL > 0 {
		page.DefinitionLevelHistogram = make([]int64, maxDL+1)
		_ = slice.forEachChunk(func(_ int, _ []any, dls, _ []int32) error {
			for _, dl := range dls {
				page.DefinitionLevelHistogram[dl]++
			}
			return nil
		})
	}

	// The walk below is the cost omitstats is reached for; the counts above are not.
	if page.Info != nil && page.Info.OmitStats {
		return
	}
	// Per the spec this is the byte size excluding 4-byte length prefixes.
	if page.Schema != nil && page.Schema.Type != nil && *page.Schema.Type == format.Type_BYTE_ARRAY {
		var totalBytes int64
		_ = slice.forEachChunk(func(_ int, vals []any, dls, _ []int32) error {
			for idx, v := range vals {
				if v == nil || (dls != nil && dls[idx] != maxDL) {
					continue
				}
				if s, ok := v.(string); ok {
					totalBytes += int64(len(s))
				} else if b, ok := v.([]byte); ok {
					totalBytes += int64(len(b))
				}
			}
			return nil
		})
		page.UnencodedByteArrayDataBytes = &totalBytes
	}
}

// setPageStatistics sets min, max and null count, writing the deprecated Min/Max (PARQUET-251)
// only for signed sort orders.
func (page *Page) setPageStatistics(stats *format.Statistics) error {
	signed := common.IsSignedSortOrder(page.Schema.Type, page.Schema.ConvertedType, page.Schema.LogicalType)
	if page.MaxVal != nil {
		tmpBuf, err := encoding.WritePlain([]any{page.MaxVal}, *page.Schema.Type)
		if err != nil {
			return fmt.Errorf("encode page max statistic: %w", err)
		}
		if *page.Schema.Type == format.Type_BYTE_ARRAY {
			tmpBuf = tmpBuf[4:]
		}
		stats.MaxValue = tmpBuf
		stats.IsMaxValueExact = common.ToPtr(true)
		if signed {
			stats.Max = tmpBuf
		}
	}
	if page.MinVal != nil {
		tmpBuf, err := encoding.WritePlain([]any{page.MinVal}, *page.Schema.Type)
		if err != nil {
			return fmt.Errorf("encode page min statistic: %w", err)
		}
		if *page.Schema.Type == format.Type_BYTE_ARRAY {
			tmpBuf = tmpBuf[4:]
		}
		stats.MinValue = tmpBuf
		stats.IsMinValueExact = common.ToPtr(true)
		if signed {
			stats.Min = tmpBuf
		}
	}
	stats.NullCount = page.NullCount
	return nil
}

// collectNonNullValues gathers non-null values from slice for EncodingValues.
// When the page stays inside one chunk with no nulls, it returns that chunk sub-slice without copying.
func collectNonNullValues(slice pageSlice, se *format.SchemaElement, nonNullHint int) ([]any, error) {
	if vals, dls, ok := slice.singleChunk(); ok {
		return collectSingleChunkNonNull(vals, dls, slice.start, slice.buf.MaxDefinitionLevel, se, nonNullHint)
	}
	maxDL := slice.buf.MaxDefinitionLevel
	valuesBuf := make([]any, 0, nonNullHint)
	err := slice.forEachChunk(func(base int, vals []any, dls, _ []int32) error {
		for i, v := range vals {
			if dls != nil && dls[i] != maxDL {
				continue
			}
			if v == nil {
				return checkNilAtMaxDL(se, base+i)
			}
			valuesBuf = append(valuesBuf, v)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return valuesBuf, nil
}

func collectSingleChunkNonNull(vals []any, dls []int32, base int, maxDL int32, se *format.SchemaElement, nonNullHint int) ([]any, error) {
	var valuesBuf []any
	for i, v := range vals {
		if dls != nil && dls[i] != maxDL {
			if valuesBuf == nil {
				valuesBuf = make([]any, i, max(nonNullHint, i))
				copy(valuesBuf[:i], vals[:i])
			}
			continue
		}
		if v == nil {
			return nil, checkNilAtMaxDL(se, base+i)
		}
		if valuesBuf != nil {
			valuesBuf = append(valuesBuf, v)
		}
	}
	if valuesBuf == nil {
		return vals, nil
	}
	return valuesBuf, nil
}

func (page *Page) dataPageCompress(slice pageSlice, nonNullHint int, compressType format.CompressionCodec, c *compress.Compressor) ([]byte, error) {
	ln := slice.len()

	valuesBuf, err := collectNonNullValues(slice, page.Schema, nonNullHint)
	if err != nil {
		return nil, err
	}
	valuesRawBuf, err := page.EncodingValues(valuesBuf)
	if err != nil {
		return nil, fmt.Errorf("encode data page values: %w", err)
	}

	var definitionLevelBuf []byte
	if slice.buf.MaxDefinitionLevel > 0 {
		definitionLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32Chunks(
			slice.levelChunks(false),
			int32(bits.Len32(uint32(slice.buf.MaxDefinitionLevel))),
		)
		if err != nil {
			return nil, fmt.Errorf("encode definition levels: %w", err)
		}
	}

	var repetitionLevelBuf []byte
	if slice.buf.MaxRepetitionLevel > 0 {
		repetitionLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32Chunks(
			slice.levelChunks(true),
			int32(bits.Len32(uint32(slice.buf.MaxRepetitionLevel))),
		)
		if err != nil {
			return nil, fmt.Errorf("encode repetition levels: %w", err)
		}
	}

	dataBuf := slices.Concat(repetitionLevelBuf, definitionLevelBuf, valuesRawBuf)
	dataEncodeBuf, err := resolveCompressor(c).Compress(dataBuf, compressType)
	if err != nil {
		return nil, fmt.Errorf("compress data page: %w", err)
	}

	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE
	page.Header.CompressedPageSize = h.narrow(len(dataEncodeBuf), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(dataBuf), "uncompressed page size")
	page.Header.DataPageHeader = format.NewDataPageHeader()
	page.Header.DataPageHeader.NumValues = h.narrow(ln, "value count")
	page.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.Encoding = page.Info.Encoding
	if h.err != nil {
		return nil, h.err
	}

	page.Header.DataPageHeader.Statistics = format.NewStatistics()
	if err = page.setPageStatistics(page.Header.DataPageHeader.Statistics); err != nil {
		return nil, fmt.Errorf("set page statistics: %w", err)
	}

	return dataEncodeBuf, nil
}

// dataPageV2Compress compresses a data page v2 and populates the page header.
// Returns (repetitionLevels, definitionLevels, compressedValues, error).
func (page *Page) dataPageV2Compress(slice pageSlice, nonNullHint int, compressType format.CompressionCodec, c *compress.Compressor) ([]byte, []byte, []byte, error) {
	ln := slice.len()

	valuesBuf, err := collectNonNullValues(slice, page.Schema, nonNullHint)
	if err != nil {
		return nil, nil, nil, err
	}
	valuesRawBuf, err := page.EncodingValues(valuesBuf)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("encode v2 page values: %w", err)
	}

	var definitionLevelBuf []byte
	if slice.buf.MaxDefinitionLevel > 0 {
		definitionLevelBuf = encoding.WriteRLEInt32Chunks(
			slice.levelChunks(false),
			int32(bits.Len32(uint32(slice.buf.MaxDefinitionLevel))),
		)
	}

	var r0Num int32
	var repetitionLevelBuf []byte
	if slice.buf.MaxRepetitionLevel > 0 {
		rlChunks := slice.levelChunks(true)
		repetitionLevelBuf = encoding.WriteRLEInt32Chunks(
			rlChunks,
			int32(bits.Len32(uint32(slice.buf.MaxRepetitionLevel))),
		)
		for _, chunk := range rlChunks {
			for _, rl := range chunk {
				if rl == 0 {
					r0Num++
				}
			}
		}
	} else {
		// When MaxRepetitionLevel is 0, every entry is a top-level row.
		r0Num = int32(ln)
	}

	dataEncodeBuf, err := resolveCompressor(c).Compress(valuesRawBuf, compressType)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("compress v2 page: %w", err)
	}

	// Like PyArrow, store data that compression did not shrink uncompressed, with
	// is_compressed=false.
	isCompressed := len(dataEncodeBuf) < len(valuesRawBuf)
	if !isCompressed {
		dataEncodeBuf = valuesRawBuf
	}

	// NumRows and NumNulls never exceed NumValues, so checking it covers them.
	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE_V2
	page.Header.CompressedPageSize = h.narrow(len(dataEncodeBuf)+len(definitionLevelBuf)+len(repetitionLevelBuf), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(valuesRawBuf)+len(definitionLevelBuf)+len(repetitionLevelBuf), "uncompressed page size")
	page.Header.DataPageHeaderV2 = format.NewDataPageHeaderV2()
	page.Header.DataPageHeaderV2.NumValues = h.narrow(ln, "value count")
	page.Header.DataPageHeaderV2.NumNulls = int32(ln - len(valuesBuf))
	page.Header.DataPageHeaderV2.NumRows = r0Num
	page.Header.DataPageHeaderV2.Encoding = page.Info.Encoding

	page.Header.DataPageHeaderV2.DefinitionLevelsByteLength = h.narrow(len(definitionLevelBuf), "definition levels byte length")
	page.Header.DataPageHeaderV2.RepetitionLevelsByteLength = h.narrow(len(repetitionLevelBuf), "repetition levels byte length")
	page.Header.DataPageHeaderV2.IsCompressed = isCompressed
	if h.err != nil {
		return nil, nil, nil, h.err
	}

	page.Header.DataPageHeaderV2.Statistics = format.NewStatistics()
	if err = page.setPageStatistics(page.Header.DataPageHeaderV2.Statistics); err != nil {
		return nil, nil, nil, fmt.Errorf("set v2 page statistics: %w", err)
	}

	return repetitionLevelBuf, definitionLevelBuf, dataEncodeBuf, nil
}
