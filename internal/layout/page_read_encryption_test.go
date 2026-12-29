package layout

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/common"
	"github.com/parquet-tools/parquet-go/internal/encryption"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

func TestReadPageRawDataEncrypted(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	body := []byte{0x2A, 0x00, 0x00, 0x00}
	header := &format.PageHeader{
		Type:                 format.PageType_DATA_PAGE,
		CompressedPageSize:   int32(len(body)),
		UncompressedPageSize: int32(len(body)),
		DataPageHeader: &format.DataPageHeader{
			NumValues:               1,
			Encoding:                format.Encoding_PLAIN,
			DefinitionLevelEncoding: format.Encoding_RLE,
			RepetitionLevelEncoding: format.Encoding_RLE,
		},
	}

	tests := []struct {
		name      string
		algorithm PageEncryptionAlgorithm
		body      []byte
	}{
		{
			name:      "AES GCM",
			algorithm: PageEncryptionAESGCM,
			body:      encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDataPage), body),
		},
		{
			name:      "AES GCM CTR",
			algorithm: PageEncryptionAESGCMCTR,
			body:      encryptPageCTRModule(t, key, body),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			headerModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDataPageHeader), serializePageHeader(t, header))
			thriftReader := encryptedPageReader(headerModule, tt.body)
			page, err := ReadPageRawData(thriftReader, testSchemaHandler(t), metaLeaf(testSchemaHandler(t), testColumnMetaData()), testColumnMetaData(), &PageReadOptions{
				MaxPageSize: 100,
				Decryptor: &PageDecryptor{
					Algorithm:     tt.algorithm,
					Key:           key,
					AADPrefix:     aadPrefix,
					AADFileUnique: fileUnique,
				},
			})

			require.NoError(t, err)
			require.Equal(t, format.PageType_DATA_PAGE, page.Header.GetType())
			require.Equal(t, body, page.RawData)
		})
	}
}

func TestReadPageRawDataEncryptedDictionaryHeader(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	body := []byte{0x2A, 0x00, 0x00, 0x00}
	header := &format.PageHeader{
		Type:                 format.PageType_DICTIONARY_PAGE,
		CompressedPageSize:   int32(len(body)),
		UncompressedPageSize: int32(len(body)),
		DictionaryPageHeader: &format.DictionaryPageHeader{
			NumValues: 1,
			Encoding:  format.Encoding_PLAIN,
		},
	}

	headerModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDictionaryPageHeader), serializePageHeader(t, header))
	bodyModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDictionaryPage), body)
	decryptedHeader, err := DecryptPageHeader(context.Background(), headerModule[4:], &PageDecryptor{
		Algorithm:     PageEncryptionAESGCM,
		Key:           key,
		AADPrefix:     aadPrefix,
		AADFileUnique: fileUnique,
	})
	require.NoError(t, err)
	require.Equal(t, format.PageType_DICTIONARY_PAGE, decryptedHeader.GetType())
	// A replayed copy of the dictionary page follows the original.
	pages := encryptedPageReader(headerModule, bodyModule, headerModule, bodyModule)
	opt := &PageReadOptions{
		MaxPageSize: 100,
		Decryptor: &PageDecryptor{
			Algorithm:     PageEncryptionAESGCM,
			Key:           key,
			AADPrefix:     aadPrefix,
			AADFileUnique: fileUnique,
		},
	}
	page, err := ReadPageRawData(pages, testSchemaHandler(t), metaLeaf(testSchemaHandler(t), testColumnMetaData()), testColumnMetaData(), opt)
	require.NoError(t, err)
	require.Equal(t, format.PageType_DICTIONARY_PAGE, page.Header.GetType())
	require.Equal(t, body, page.RawData)

	_, err = ReadPageRawData(pages, testSchemaHandler(t), metaLeaf(testSchemaHandler(t), testColumnMetaData()), testColumnMetaData(), opt)
	require.ErrorContains(t, err, "decrypt page header")
}

func TestEncryptedPageCRC(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	body := []byte{0x2A, 0x00, 0x00, 0x00}
	headers := map[string]*format.PageHeader{
		"v1": {
			Type: format.PageType_DATA_PAGE,
			DataPageHeader: &format.DataPageHeader{
				NumValues:               1,
				Encoding:                format.Encoding_PLAIN,
				DefinitionLevelEncoding: format.Encoding_RLE,
				RepetitionLevelEncoding: format.Encoding_RLE,
			},
		},
		"v2": {
			Type:             format.PageType_DATA_PAGE_V2,
			DataPageHeaderV2: &format.DataPageHeaderV2{NumValues: 1, NumRows: 1, Encoding: format.Encoding_PLAIN},
		},
		"dictionary": {
			Type:                 format.PageType_DICTIONARY_PAGE,
			DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: 1, Encoding: format.Encoding_PLAIN},
		},
	}
	algorithms := map[string]PageEncryptionAlgorithm{"gcm": PageEncryptionAESGCM, "ctr": PageEncryptionAESGCMCTR}
	schemaHandler, colMetaData := testSchemaHandler(t), testColumnMetaData()
	index := metaLeaf(schemaHandler, colMetaData)
	readers := map[string]func(*thrift.TBufferedTransport, PageReadOptions) error{
		"ReadPage": func(r *thrift.TBufferedTransport, opt PageReadOptions) error {
			_, _, _, err := ReadPage(r, schemaHandler, index, colMetaData, &opt)
			return err
		},
		"ReadPageRawData": func(r *thrift.TBufferedTransport, opt PageReadOptions) error {
			_, err := ReadPageRawData(r, schemaHandler, index, colMetaData, &opt)
			return err
		},
	}

	for pageType, header := range headers {
		headerType, bodyType := encryption.ModuleDataPageHeader, encryption.ModuleDataPage
		if pageType == "dictionary" {
			headerType, bodyType = encryption.ModuleDictionaryPageHeader, encryption.ModuleDictionaryPage
		}
		for algorithmName, algorithm := range algorithms {
			bodyModule := encryptPageCTRModule(t, key, body)
			if algorithm == PageEncryptionAESGCM {
				bodyModule = encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, bodyType), body)
			}
			// The format specification defines the CRC over the page as written to disk, after encryption.
			storedCRC := int32(crc32.ChecksumIEEE(bodyModule))
			for name, tc := range map[string]struct {
				crc    *int32
				mode   common.CRCMode
				errMsg string
			}{
				"stored bytes, auto":      {&storedCRC, common.CRCAuto, ""},
				"stored bytes, strict":    {&storedCRC, common.CRCStrict, ""},
				"decrypted bytes, auto":   {common.ToPtr(int32(crc32.ChecksumIEEE(body))), common.CRCAuto, "page CRC mismatch"},
				"without length, auto":    {common.ToPtr(int32(crc32.ChecksumIEEE(bodyModule[4:]))), common.CRCAuto, "page CRC mismatch"},
				"decrypted bytes, ignore": {common.ToPtr(int32(crc32.ChecksumIEEE(body))), common.CRCIgnore, ""},
				"absent, auto":            {nil, common.CRCAuto, ""},
				"absent, strict":          {nil, common.CRCStrict, "page CRC required but not present"},
			} {
				sealed := *header
				sealed.UncompressedPageSize, sealed.CompressedPageSize, sealed.Crc = int32(len(body)), int32(len(bodyModule)), tc.crc
				headerModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, headerType), serializePageHeader(t, &sealed))
				for readerName, read := range readers {
					t.Run(strings.Join([]string{pageType, algorithmName, name, readerName}, "/"), func(t *testing.T) {
						t.Parallel()
						err := read(encryptedPageReader(headerModule, bodyModule), PageReadOptions{
							CRCMode: tc.mode,
							Decryptor: &PageDecryptor{
								Algorithm:     algorithm,
								Key:           key,
								AADPrefix:     aadPrefix,
								AADFileUnique: fileUnique,
							},
						})
						if tc.errMsg == "" {
							require.NoError(t, err)
							return
						}
						require.ErrorIs(t, err, perr.ErrInvalidFile)
						require.ErrorContains(t, err, tc.errMsg)
					})
				}
			}
		}
	}
}

func TestEncryptedPageErrors(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	aadPrefix := []byte("prefix")
	fileUnique := []byte("file-unique")
	decryptor := &PageDecryptor{
		Algorithm:     PageEncryptionAESGCM,
		Key:           key,
		AADPrefix:     aadPrefix,
		AADFileUnique: fileUnique,
	}

	_, err := readPageHeader(encryptedPageReader([]byte{1, 2}), PageReadOptions{
		MaxPageSize: 100,
		Decryptor:   decryptor,
	})
	require.ErrorContains(t, err, "read encrypted module length")

	dataHeader := &format.PageHeader{
		Type:                 format.PageType_DATA_PAGE,
		CompressedPageSize:   4,
		UncompressedPageSize: 4,
		DataPageHeader: &format.DataPageHeader{
			NumValues:               1,
			Encoding:                format.Encoding_PLAIN,
			DefinitionLevelEncoding: format.Encoding_RLE,
			RepetitionLevelEncoding: format.Encoding_RLE,
		},
	}
	headerModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDataPageHeader), serializePageHeader(t, dataHeader))
	badDecryptor := *decryptor
	badDecryptor.AADPrefix = []byte("wrong")
	_, err = decryptPageHeader(context.Background(), headerModule[4:], &badDecryptor)
	require.ErrorContains(t, err, "decrypt page header")

	indexHeader := &format.PageHeader{
		Type:                 format.PageType_INDEX_PAGE,
		CompressedPageSize:   0,
		UncompressedPageSize: 0,
	}
	indexHeaderModule := encryptPageGCMModule(t, key, pageTestAAD(aadPrefix, fileUnique, encryption.ModuleDataPageHeader), serializePageHeader(t, indexHeader))
	_, err = decryptPageHeader(context.Background(), indexHeaderModule[4:], decryptor)
	require.ErrorContains(t, err, "unsupported encrypted page type")

	_, err = ReadEncryptedPageBody(encryptedPageReader([]byte{1, 2}), dataHeader, PageReadOptions{
		MaxPageSize: 100,
		Decryptor:   decryptor,
	})
	require.ErrorContains(t, err, "read encrypted module length")

	oversized := binary.LittleEndian.AppendUint32(nil, DefaultMaxPageSize+1)
	_, err = ReadEncryptedPageBody(encryptedPageReader(oversized), dataHeader, PageReadOptions{Decryptor: decryptor})
	require.EqualError(t, err, "read encrypted page module: page size 268435457 exceeds limit 268435456 (see reader.WithMaxPageSize)")

	badBody := encryptPageGCMModule(t, key, []byte("wrong aad"), []byte{1, 2, 3, 4})
	_, err = ReadEncryptedPageBody(encryptedPageReader(badBody), dataHeader, PageReadOptions{
		MaxPageSize: 100,
		Decryptor:   decryptor,
	})
	require.ErrorContains(t, err, "decrypt AES-GCM module")
}

func testSchemaHandler(t *testing.T) *schema.SchemaHandler {
	t.Helper()
	return testSchemaHandlerWith(t, format.FieldRepetitionType_REQUIRED)
}

// testSchemaHandlerWith returns the test schema with its column at repetition, which sets the column's levels.
func testSchemaHandlerWith(t *testing.T, repetition format.FieldRepetitionType) *schema.SchemaHandler {
	t.Helper()
	sh, err := schema.NewSchemaHandlerFromSchemaList([]*format.SchemaElement{
		{
			Name:           "parquet_go_root",
			NumChildren:    common.ToPtr(int32(1)),
			RepetitionType: common.ToPtr(format.FieldRepetitionType_REQUIRED),
		},
		{
			Name:           "test_col",
			Type:           common.ToPtr(format.Type_INT32),
			RepetitionType: common.ToPtr(repetition),
		},
	})
	require.NoError(t, err)
	return sh
}

func testColumnMetaData() *format.ColumnMetaData {
	return &format.ColumnMetaData{
		Type:         format.Type_INT32,
		Codec:        format.CompressionCodec_UNCOMPRESSED,
		PathInSchema: []string{"test_col"},
	}
}

func TestDecryptPageHeaderBindsModuleType(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	prefix, unique := []byte("prefix"), []byte("file-unique")
	dict := &format.PageHeader{
		Type: format.PageType_DICTIONARY_PAGE, CompressedPageSize: 4, UncompressedPageSize: 4,
		DictionaryPageHeader: &format.DictionaryPageHeader{NumValues: 1, Encoding: format.Encoding_PLAIN},
	}
	data := &format.PageHeader{
		Type: format.PageType_DATA_PAGE, CompressedPageSize: 4, UncompressedPageSize: 4,
		DataPageHeader: &format.DataPageHeader{
			NumValues: 1, Encoding: format.Encoding_PLAIN,
			DefinitionLevelEncoding: format.Encoding_RLE, RepetitionLevelEncoding: format.Encoding_RLE,
		},
	}
	tests := []struct {
		name           string
		header         *format.PageHeader
		module         encryption.ModuleType
		ordinal        int16 // the data pages read before this header
		pastDictionary bool
		wantErr        string
	}{
		{"dictionary header first", dict, encryption.ModuleDictionaryPageHeader, 0, false, ""},
		{"first data header", data, encryption.ModuleDataPageHeader, 0, false, ""},
		{"first data header after the dictionary", data, encryption.ModuleDataPageHeader, 0, true, ""},
		{"later data header", data, encryption.ModuleDataPageHeader, 2, true, ""},
		// The dictionary header's AAD has no ordinal, so only the decryptor's state rejects a copy.
		{"dictionary header after a data page", dict, encryption.ModuleDictionaryPageHeader, 1, true, "decrypt page header"},
		{"second dictionary header", dict, encryption.ModuleDictionaryPageHeader, 0, true, "decrypt page header"},
		{"data header sealed as a dictionary header", data, encryption.ModuleDictionaryPageHeader, 0, false, "DATA_PAGE header was sealed as another module type"},
		{"dictionary header sealed as a data header", dict, encryption.ModuleDataPageHeader, 0, false, "DICTIONARY_PAGE header was sealed as another module type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			aad := encryption.AAD(prefix, unique, tt.module, 0, 0, tt.ordinal)
			module := encryptPageGCMModule(t, key, aad, serializePageHeader(t, tt.header))
			decryptor := &PageDecryptor{
				Algorithm: PageEncryptionAESGCM, Key: key, AADPrefix: prefix, AADFileUnique: unique,
				PageOrdinal: tt.ordinal, PastDictionary: tt.pastDictionary,
			}
			got, err := decryptPageHeader(context.Background(), module[4:], decryptor)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.header.Type, got.Type)
			require.True(t, decryptor.PastDictionary)
		})
	}
}

func TestDecryptPageHeaderInvalid(t *testing.T) {
	t.Parallel()

	key := []byte("0123456789abcdef")
	prefix, unique := []byte("prefix"), []byte("file-unique")
	index := serializePageHeader(t, &format.PageHeader{Type: format.PageType_INDEX_PAGE, IndexPageHeader: format.NewIndexPageHeader()})
	for name, tt := range map[string]struct {
		plain   []byte
		key     []byte
		want    error
		wantErr string
	}{
		"malformed header":      {bytes.Repeat([]byte{0xFF}, 16), key, perr.ErrInvalidFile, "decode decrypted page header"},
		"unsupported page type": {index, key, perr.ErrInvalidFile, "unsupported encrypted page type: INDEX_PAGE"},
		"wrong key":             {index, []byte("fedcba9876543210"), perr.ErrDecryption, "decrypt page header"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			module := encryptPageGCMModule(t, tt.key, encryption.AAD(prefix, unique, encryption.ModuleDataPageHeader, 0, 0, 0), tt.plain)
			_, err := DecryptPageHeader(context.Background(), module[4:], &PageDecryptor{
				Algorithm: PageEncryptionAESGCM, Key: key, AADPrefix: prefix, AADFileUnique: unique,
			})
			require.ErrorIs(t, err, tt.want)
			require.ErrorContains(t, err, tt.wantErr)
			require.Equal(t, tt.want == perr.ErrInvalidFile, errors.Is(err, perr.ErrInvalidFile))
		})
	}
}

func pageTestAAD(prefix, fileUnique []byte, moduleType encryption.ModuleType) []byte {
	return encryption.AAD(prefix, fileUnique, moduleType, 0, 0, 0)
}

func encryptedPageReader(modules ...[]byte) *thrift.TBufferedTransport {
	mem := thrift.NewTMemoryBuffer()
	for _, module := range modules {
		_, _ = mem.Write(module)
	}
	return thrift.NewTBufferedTransport(mem, 1024)
}

func serializePageHeader(t *testing.T, header *format.PageHeader) []byte {
	t.Helper()
	transport := thrift.NewTMemoryBufferLen(1024)
	protocol := thrift.NewTCompactProtocolConf(transport, &thrift.TConfiguration{})
	require.NoError(t, header.Write(context.Background(), protocol))
	require.NoError(t, protocol.Flush(context.Background()))
	return transport.Bytes()
}

func encryptPageGCMModule(t *testing.T, key, aad, plaintext []byte) []byte {
	t.Helper()
	nonce := []byte("123456789012")
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	gcm, err := cipher.NewGCMWithNonceSize(block, len(nonce))
	require.NoError(t, err)
	body := append(append([]byte{}, nonce...), gcm.Seal(nil, nonce, plaintext, aad)...)
	return pageModule(body)
}

func encryptPageCTRModule(t *testing.T, key, plaintext []byte) []byte {
	t.Helper()
	nonce := []byte("123456789012")
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	iv := make([]byte, aes.BlockSize)
	copy(iv, nonce)
	iv[aes.BlockSize-1] = 1
	ciphertext := make([]byte, len(plaintext))
	cipher.NewCTR(block, iv).XORKeyStream(ciphertext, plaintext)
	return pageModule(append(append([]byte{}, nonce...), ciphertext...))
}

func pageModule(body []byte) []byte {
	var buf bytes.Buffer
	var length [4]byte
	binary.LittleEndian.PutUint32(length[:], uint32(len(body)))
	buf.Write(length[:])
	buf.Write(body)
	return buf.Bytes()
}
