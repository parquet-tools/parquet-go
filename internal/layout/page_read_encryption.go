package layout

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/apache/thrift/lib/go/thrift"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// PageEncryptionAlgorithm identifies the Parquet page encryption algorithm.
type PageEncryptionAlgorithm int

const (
	PageEncryptionAESGCM PageEncryptionAlgorithm = iota + 1
	PageEncryptionAESGCMCTR
)

// PageDecryptor carries the state needed to decrypt encrypted page modules.
type PageDecryptor struct {
	Algorithm       PageEncryptionAlgorithm
	Key             []byte
	AADPrefix       []byte
	AADFileUnique   []byte
	RowGroupOrdinal int16
	ColumnOrdinal   int16
	PageOrdinal     int16
	PastDictionary  bool // the chunk's dictionary page, if it has one, is behind the reader
}

// DecryptPageHeader decrypts and parses an encrypted page header module using ctx.
func DecryptPageHeader(ctx context.Context, module []byte, decryptor *PageDecryptor) (*format.PageHeader, error) {
	return decryptPageHeader(ctx, module, decryptor)
}

func decryptPageHeader(ctx context.Context, module []byte, decryptor *PageDecryptor) (*format.PageHeader, error) {
	tries := []encryption.ModuleType{encryption.ModuleDataPageHeader}
	// A dictionary header's AAD has no page ordinal, so only the chunk's first page may be one.
	if decryptor.PageOrdinal == 0 && !decryptor.PastDictionary {
		tries = append(tries, encryption.ModuleDictionaryPageHeader)
	}
	var lastErr error
	for _, moduleType := range tries {
		aad := pageAAD(decryptor, moduleType)
		plain, err := encryption.DecryptGCM(decryptor.Key, aad, module)
		if err != nil {
			lastErr = err
			continue
		}
		pageHeader, err := readPageHeaderFromBytes(ctx, plain)
		if err != nil {
			return nil, perr.Errorf(perr.ErrInvalidFile, "decode decrypted page header: %w", err)
		}
		pageType := pageHeader.GetType()
		isData := pageType == format.PageType_DATA_PAGE || pageType == format.PageType_DATA_PAGE_V2
		if !isData && pageType != format.PageType_DICTIONARY_PAGE {
			return nil, perr.Errorf(perr.ErrInvalidFile, "unsupported encrypted page type: %v", pageType)
		}
		if isData != (moduleType == encryption.ModuleDataPageHeader) {
			return nil, perr.Errorf(perr.ErrDecryption, "encrypted %v header was sealed as another module type", pageType)
		}
		decryptor.PastDictionary = true
		return pageHeader, nil
	}
	return nil, fmt.Errorf("decrypt page header: %w", lastErr)
}

func readPageHeaderFromBytes(ctx context.Context, buf []byte) (*format.PageHeader, error) {
	protocol := thrift.NewTCompactProtocolConf(thrift.NewStreamTransportR(bytes.NewReader(buf)), &thrift.TConfiguration{})
	pageHeader := format.NewPageHeader()
	if err := pageHeader.Read(ctx, protocol); err != nil {
		return nil, fmt.Errorf("decode page header: %w", err)
	}
	return pageHeader, nil
}

// ReadEncryptedPageBody reads a page body from r, checks its CRC and decrypts it with opt.Decryptor.
func ReadEncryptedPageBody(r io.Reader, pageHeader *format.PageHeader, opt PageReadOptions) ([]byte, error) {
	module, err := ReadPageModule(r, ResolveSizeLimit(opt.MaxPageSize, DefaultMaxPageSize))
	if err != nil {
		return nil, fmt.Errorf("read encrypted page module: %w", err)
	}
	if opt.CRCMode != common.CRCIgnore {
		// The CRC is over the page as written to disk, so it includes the module's length prefix.
		length := binary.LittleEndian.AppendUint32(nil, uint32(len(module)))
		if err := CheckPageCRC(pageHeader, opt.CRCMode, length, module); err != nil {
			return nil, err
		}
	}

	var body []byte
	if opt.Decryptor.Algorithm == PageEncryptionAESGCMCTR {
		body, err = encryption.DecryptCTR(opt.Decryptor.Key, module)
	} else {
		body, err = encryption.DecryptGCM(opt.Decryptor.Key, pageAAD(opt.Decryptor, encryptedPageModuleType(pageHeader)), module)
	}
	if err != nil {
		return nil, fmt.Errorf("decrypt page body: %w", err)
	}
	return body, nil
}

func encryptedPageModuleType(pageHeader *format.PageHeader) encryption.ModuleType {
	if pageHeader.GetType() == format.PageType_DICTIONARY_PAGE {
		return encryption.ModuleDictionaryPage
	}
	return encryption.ModuleDataPage
}

func pageAAD(decryptor *PageDecryptor, moduleType encryption.ModuleType) []byte {
	pageOrdinal := decryptor.PageOrdinal
	if moduleType == encryption.ModuleDictionaryPage || moduleType == encryption.ModuleDictionaryPageHeader {
		pageOrdinal = 0
	}
	return encryption.AAD(
		decryptor.AADPrefix,
		decryptor.AADFileUnique,
		moduleType,
		decryptor.RowGroupOrdinal,
		decryptor.ColumnOrdinal,
		pageOrdinal,
	)
}
