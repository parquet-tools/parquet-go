package layout

import (
	"fmt"
	"math/bits"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/compress"
	"github.com/parquet-tools/parquet-go/internal/encoding"
)

func bufferToPlainFallback(buf *TableBuffer, start int, opt PageWriteOption) ([]*Page, int64, error) {
	plainBuf := *buf
	plainInfo := *buf.Info
	plainInfo.Encoding = format.Encoding_PLAIN
	plainBuf.Info = &plainInfo
	return buildPlainDataPages(&plainBuf, start, opt)
}

// checkNilAtMaxDL returns the error for a nil value where definition levels indicate a present value.
func checkNilAtMaxDL(se *format.SchemaElement, idx int) error {
	if se.GetRepetitionType() == format.FieldRepetitionType_REQUIRED {
		return fmt.Errorf("nil value encountered for REQUIRED field at index %d", idx)
	}
	return fmt.Errorf("nil value encountered at max definition level at index %d", idx)
}

// TableBufferToDictDataPagesWithOption converts a chunked TableBuffer to dictionary-encoded data pages.
func TableBufferToDictDataPagesWithOption(dictRec *DictRecType, buf *TableBuffer, opt PageWriteOption) ([]*Page, int64, error) {
	var totSize int64 = 0
	totalLn := buf.Len()
	if totalLn == 0 {
		return []*Page{}, 0, nil
	}
	if dictRec.full {
		pages, size, err := bufferToPlainFallback(buf, 0, opt)
		if err != nil {
			return nil, 0, fmt.Errorf("build plain fallback pages: %w", err)
		}
		return pages, size, nil
	}
	res := make([]*Page, 0)
	i := 0

	pT, cT, logT, omitStats := buf.Schema.Type, buf.Schema.ConvertedType, buf.Schema.LogicalType, buf.Info.OmitStats

	for i < totalLn {
		funcTable, err := common.FindFuncTable(pT, cT, logT)
		if err != nil {
			return nil, 0, fmt.Errorf("find func table for given types [%v, %v, %v]: %w", pT, cT, logT, err)
		}

		dictLength, dictSize := len(dictRec.DictSlice), dictRec.size
		scan, err := scanDictPageValues(buf, dictRec, i, opt.PageSize, omitStats, funcTable)
		if err != nil {
			return nil, 0, fmt.Errorf("scan dict page values at %d: %w", i, err)
		}
		if scan.dictionaryFull {
			dictRec.rollback(dictLength, dictSize)
			plainPages, plainSize, plainErr := bufferToPlainFallback(buf, i, opt)
			if plainErr != nil {
				return nil, 0, fmt.Errorf("build plain fallback pages at %d: %w", i, plainErr)
			}
			res = append(res, plainPages...)
			totSize += plainSize
			break
		}

		slice := pageSlice{buf: buf, start: i, end: scan.endIdx}
		if _, err := encoding.Int32Length(slice.len(), "page header value count"); err != nil {
			return nil, 0, err
		}

		page := NewDataPage()
		page.PageSize = opt.PageSize

		setPageStats(page, pageStats{
			slice:     slice,
			minVal:    scan.minVal,
			maxVal:    scan.maxVal,
			nullCount: scan.nullCount,
		}, omitStats, buf.Schema)
		page.Schema = buf.Schema
		page.CompressType = opt.CompressType
		page.Path = buf.Path
		page.Info = buf.Info

		page.computeLevelHistograms(slice)

		if err = page.encodeDictLevels(slice, opt.DataPageVersion); err != nil {
			return nil, 0, fmt.Errorf("encode dict page levels: %w", err)
		}

		bitWidth := int32(0)
		if len(dictRec.DictSlice) > 1 {
			bitWidth = int32(bits.Len(uint(len(dictRec.DictSlice) - 1)))
		}
		if err = compressAndSerializeDictDataPage(page, bitWidth, scan.values, opt); err != nil {
			return nil, 0, fmt.Errorf("compress and serialize dict data page: %w", err)
		}
		page.dictionaryIndices = append([]int32{}, scan.values...)

		totSize += int64(len(page.RawData))
		res = append(res, page)
		i = scan.endIdx
	}
	return res, totSize, nil
}

// encodeDictLevels encodes and caches definition/repetition levels once, because they do not depend
// on the row group's final dictionary bit width. Callers must have already populated page.NumRows.
func (page *Page) encodeDictLevels(slice pageSlice, dataPageVersion int32) error {
	page.dictNumValues = slice.len()
	page.dictDefLevelBuf = nil
	page.dictRepLevelBuf = nil

	if slice.buf == nil {
		return nil
	}

	var err error
	if slice.buf.MaxDefinitionLevel > 0 {
		bw := int32(bits.Len32(uint32(slice.buf.MaxDefinitionLevel)))
		if dataPageVersion == 2 {
			page.dictDefLevelBuf = encoding.WriteRLEInt32Chunks(slice.levelChunks(false), bw)
		} else {
			page.dictDefLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32Chunks(slice.levelChunks(false), bw)
			if err != nil {
				return fmt.Errorf("encode definition levels: %w", err)
			}
		}
	}

	if slice.buf.MaxRepetitionLevel > 0 {
		bw := int32(bits.Len32(uint32(slice.buf.MaxRepetitionLevel)))
		if dataPageVersion == 2 {
			page.dictRepLevelBuf = encoding.WriteRLEInt32Chunks(slice.levelChunks(true), bw)
		} else {
			page.dictRepLevelBuf, err = encoding.WriteRLEBitPackedHybridInt32Chunks(slice.levelChunks(true), bw)
			if err != nil {
				return fmt.Errorf("encode repetition levels: %w", err)
			}
		}
	}
	return nil
}

// FinalizeDictDataPagesWithOption rewrites buffered pages with bitWidth.
func FinalizeDictDataPagesWithOption(pages []*Page, bitWidth int32, opt PageWriteOption) error {
	for i, page := range pages {
		if page == nil || page.dictionaryIndices == nil {
			continue
		}
		if err := compressAndSerializeDictDataPage(page, bitWidth, page.dictionaryIndices, opt); err != nil {
			return fmt.Errorf("finalize dict data page %d: %w", i, err)
		}
		page.dictionaryIndices = nil
		page.dictDefLevelBuf = nil
		page.dictRepLevelBuf = nil
	}
	return nil
}

func compressAndSerializeDictDataPage(page *Page, bitWidth int32, values []int32, opt PageWriteOption) error {
	if opt.DataPageVersion == 2 {
		repLevels, defLevels, compressedValues, err := page.dictDataPageV2Compress(opt.CompressType, bitWidth, values, opt.Compressor)
		if err != nil {
			return fmt.Errorf("compress dict data page v2: %w", err)
		}
		return serializePage(page, opt, repLevels, defLevels, compressedValues)
	}
	compressedData, err := page.dictDataPageCompress(opt.CompressType, bitWidth, values, opt.Compressor)
	if err != nil {
		return fmt.Errorf("compress dict data page: %w", err)
	}
	return serializePage(page, opt, compressedData)
}

func (page *Page) dictDataPageCompress(compressType format.CompressionCodec, bitWidth int32, values []int32, c *compress.Compressor) ([]byte, error) {
	valuesRawBuf := []byte{byte(bitWidth)}
	valuesRawBuf = append(valuesRawBuf, encoding.WriteRLEInt32(values, bitWidth)...)

	// dataBuf = repetitionBuf + definitionBuf + valuesRawBuf
	dataBuf := make([]byte, 0, len(page.dictRepLevelBuf)+len(page.dictDefLevelBuf)+len(valuesRawBuf))
	dataBuf = append(dataBuf, page.dictRepLevelBuf...)
	dataBuf = append(dataBuf, page.dictDefLevelBuf...)
	dataBuf = append(dataBuf, valuesRawBuf...)

	dataEncodeBuf, err := resolveCompressor(c).Compress(dataBuf, compressType)
	if err != nil {
		return nil, fmt.Errorf("compress dict data: %w", err)
	}

	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE
	page.Header.CompressedPageSize = h.narrow(len(dataEncodeBuf), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(dataBuf), "uncompressed page size")
	page.Header.DataPageHeader = format.NewDataPageHeader()
	page.Header.DataPageHeader.NumValues = h.narrow(page.dictNumValues, "value count")
	page.Header.DataPageHeader.DefinitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.RepetitionLevelEncoding = format.Encoding_RLE
	page.Header.DataPageHeader.Encoding = format.Encoding_RLE_DICTIONARY
	if h.err != nil {
		return nil, h.err
	}

	page.Header.DataPageHeader.Statistics = format.NewStatistics()
	if err := page.setPageStatistics(page.Header.DataPageHeader.Statistics); err != nil {
		return nil, fmt.Errorf("set dict page statistics: %w", err)
	}

	return dataEncodeBuf, nil
}

func (page *Page) dictDataPageV2Compress(compressType format.CompressionCodec, bitWidth int32, values []int32, c *compress.Compressor) ([]byte, []byte, []byte, error) {
	valuesRawBuf := append([]byte{byte(bitWidth)}, encoding.WriteRLEInt32(values, bitWidth)...)

	definitionLevelBuf := page.dictDefLevelBuf
	repetitionLevelBuf := page.dictRepLevelBuf
	numRows := int32(page.NumRows)

	compressedValues, err := resolveCompressor(c).Compress(valuesRawBuf, compressType)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("compress dict data: %w", err)
	}
	isCompressed := len(compressedValues) < len(valuesRawBuf)
	if !isCompressed {
		compressedValues = valuesRawBuf
	}

	// NumRows and NumNulls never exceed NumValues, so checking it covers them.
	var h headerInt32s
	page.Header = format.NewPageHeader()
	page.Header.Type = format.PageType_DATA_PAGE_V2
	page.Header.CompressedPageSize = h.narrow(len(repetitionLevelBuf)+len(definitionLevelBuf)+len(compressedValues), "compressed page size")
	page.Header.UncompressedPageSize = h.narrow(len(repetitionLevelBuf)+len(definitionLevelBuf)+len(valuesRawBuf), "uncompressed page size")
	page.Header.DataPageHeaderV2 = format.NewDataPageHeaderV2()
	page.Header.DataPageHeaderV2.NumValues = h.narrow(page.dictNumValues, "value count")
	page.Header.DataPageHeaderV2.NumNulls = int32(page.dictNumValues - len(values))
	page.Header.DataPageHeaderV2.NumRows = numRows
	page.Header.DataPageHeaderV2.Encoding = format.Encoding_RLE_DICTIONARY
	page.Header.DataPageHeaderV2.DefinitionLevelsByteLength = h.narrow(len(definitionLevelBuf), "definition levels byte length")
	page.Header.DataPageHeaderV2.RepetitionLevelsByteLength = h.narrow(len(repetitionLevelBuf), "repetition levels byte length")
	page.Header.DataPageHeaderV2.IsCompressed = isCompressed
	if h.err != nil {
		return nil, nil, nil, h.err
	}
	page.Header.DataPageHeaderV2.Statistics = format.NewStatistics()
	if err := page.setPageStatistics(page.Header.DataPageHeaderV2.Statistics); err != nil {
		return nil, nil, nil, fmt.Errorf("set dict page statistics: %w", err)
	}

	return repetitionLevelBuf, definitionLevelBuf, compressedValues, nil
}
