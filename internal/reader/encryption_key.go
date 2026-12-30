package reader

import (
	"context"
	"fmt"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/columnpath"
	"github.com/parquet-tools/parquet-go/internal/perr"
)

// ErrColumnKeyRequired reports encrypted data, either a column or the file
// footer, with no configured or retrievable key. Match with errors.Is.
var ErrColumnKeyRequired = perr.ErrMissingKey

func (pr *ParquetReader) loadResolvedFooterKey() []byte {
	if key := pr.resolvedFooterKey.Load(); key != nil {
		return *key
	}
	return nil
}

func (pr *ParquetReader) storeResolvedFooterKey(key []byte) []byte {
	copied := append([]byte(nil), key...)
	pr.resolvedFooterKey.CompareAndSwap(nil, &copied)
	return *pr.resolvedFooterKey.Load()
}

func (pr *ParquetReader) resolveFooterKeyFromMetadata(ctx context.Context, keyMetadata []byte) ([]byte, error) {
	if len(pr.footerKey) > 0 {
		return pr.storeResolvedFooterKey(pr.footerKey), nil
	}
	if pr.keyRetriever != nil {
		key, err := pr.retrieveKeyFromMetadata(ctx, keyMetadata)
		if err != nil {
			return nil, fmt.Errorf("retrieve footer key: %w", err)
		}
		if len(key) > 0 {
			return pr.storeResolvedFooterKey(key), nil
		}
	}
	return nil, fmt.Errorf("%w for footer", ErrColumnKeyRequired)
}

// resolveOptionalFooterKeyFromMetadata returns the configured or retrieved footer key, or nil
// without error when there is none.
func (pr *ParquetReader) resolveOptionalFooterKeyFromMetadata(ctx context.Context, keyMetadata []byte) ([]byte, error) {
	if key := pr.loadResolvedFooterKey(); len(key) > 0 {
		return key, nil
	}
	if len(pr.footerKey) > 0 {
		return pr.storeResolvedFooterKey(pr.footerKey), nil
	}
	if pr.keyRetriever == nil {
		return nil, nil
	}
	key, err := pr.retrieveKeyFromMetadata(ctx, keyMetadata)
	if err != nil {
		return nil, fmt.Errorf("retrieve footer key: %w", err)
	}
	if len(key) == 0 {
		return nil, nil
	}
	return pr.storeResolvedFooterKey(key), nil
}

func (pr *ParquetReader) resolveFooterKey(ctx context.Context) ([]byte, error) {
	if key := pr.loadResolvedFooterKey(); len(key) > 0 {
		return key, nil
	}
	return pr.resolveFooterKeyFromMetadata(ctx, nil)
}

type keyCacheEntry struct {
	done     chan struct{}
	key      []byte
	err      error
	canceled bool
}

func (pr *ParquetReader) retrieveKeyFromMetadata(ctx context.Context, keyMetadata []byte) ([]byte, error) {
	if pr.keyRetriever == nil {
		return nil, nil
	}
	// Reject an already-canceled caller before lookup so owner and waiter behave identically and never race with a closed entry.done.
	if err := ctx.Err(); err != nil {
		return nil, perr.Errorf(perr.ErrExternal, "retrieve key: %w", err)
	}
	// key_metadata is an opaque byte sequence. The string conversion is only
	// for stable map lookup and is not intended to produce printable text.
	cacheKey := string(keyMetadata)

	for {
		entryAny, loaded := pr.keyCache.Load(cacheKey)
		if !loaded {
			entryAny, loaded = pr.keyCache.LoadOrStore(cacheKey, &keyCacheEntry{done: make(chan struct{})})
		}
		entry := entryAny.(*keyCacheEntry)
		if !loaded {
			pr.runKeyRetriever(ctx, cacheKey, keyMetadata, entry)
			if entry.err != nil {
				return nil, perr.Errorf(perr.ErrExternal, "retrieve key: %w", entry.err)
			}
			return append([]byte(nil), entry.key...), nil
		}
		select {
		case <-entry.done:
		case <-ctx.Done():
			return nil, perr.Errorf(perr.ErrExternal, "retrieve key: %w", ctx.Err())
		}
		if entry.canceled {
			// The owner deletes the entry before closing done, so a live waiter retrying here always gets a fresh entry instead of spinning.
			if ctx.Err() == nil {
				continue
			}
			return nil, perr.Errorf(perr.ErrExternal, "retrieve key: %w", ctx.Err())
		}
		if entry.err != nil {
			return nil, perr.Errorf(perr.ErrExternal, "retrieve key: %w", entry.err)
		}
		return append([]byte(nil), entry.key...), nil
	}
}

func (pr *ParquetReader) runKeyRetriever(ctx context.Context, cacheKey string, keyMetadata []byte, entry *keyCacheEntry) {
	finished := false
	defer func() {
		if !finished {
			entry.canceled = true
			pr.keyCache.CompareAndDelete(cacheKey, entry)
		}
		close(entry.done)
	}()
	key, err := pr.keyRetriever(ctx, keyMetadata)
	if err != nil {
		entry.err = err
		if ctx.Err() != nil {
			entry.canceled = true
			pr.keyCache.CompareAndDelete(cacheKey, entry)
		}
		finished = true
		return
	}
	entry.key = append([]byte(nil), key...)
	finished = true
}

func (pr *ParquetReader) resolveColumnKey(ctx context.Context, chunk *format.ColumnChunk) ([]byte, error) {
	cryptoMeta := chunk.GetCryptoMetadata()
	if cryptoMeta == nil {
		return nil, fmt.Errorf("column crypto metadata is required")
	}
	if cryptoMeta.IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pr.resolveFooterKey(ctx)
	}
	columnKeyMeta := cryptoMeta.GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKeyMeta == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	pathInSchema := columnKeyMeta.GetPathInSchema()
	if key, ok := pr.lookupColumnKey(pathInSchema); ok {
		return key, nil
	}
	displayPath := columnpath.Format(pathInSchema)
	if pr.keyRetriever != nil {
		key, err := pr.retrieveKeyFromMetadata(ctx, columnKeyMeta.GetKeyMetadata())
		if err != nil {
			return nil, fmt.Errorf("retrieve column key for %s: %w", displayPath, err)
		}
		if len(key) > 0 {
			return key, nil
		}
	}
	return nil, fmt.Errorf("%w for column %s", ErrColumnKeyRequired, displayPath)
}

// hiddenChunkError reports why a hidden chunk has no key: the retriever error open deferred, or ErrColumnKeyRequired.
func (pr *ParquetReader) hiddenChunkError(ctx context.Context, chunk *format.ColumnChunk) error {
	path := columnpath.Format(hiddenChunkPath(chunk))
	if pr == nil {
		return fmt.Errorf("%w for column %s", ErrColumnKeyRequired, path)
	}
	if _, err := pr.resolveColumnKey(ctx, chunk); err != nil {
		return err
	}
	// Open decrypts the metadata of every chunk with a key, so a key found now means that step was skipped.
	return perr.Errorf(perr.ErrDecryption, "column %s metadata was not decrypted", path)
}

func (pr *ParquetReader) resolveOptionalColumnKey(ctx context.Context, chunk *format.ColumnChunk) ([]byte, error) {
	cryptoMeta := chunk.GetCryptoMetadata()
	if cryptoMeta == nil {
		return nil, fmt.Errorf("column crypto metadata is required")
	}
	if cryptoMeta.IsSetENCRYPTION_WITH_FOOTER_KEY() {
		return pr.resolveOptionalFooterKeyFromMetadata(ctx, nil)
	}
	columnKeyMeta := cryptoMeta.GetENCRYPTION_WITH_COLUMN_KEY()
	if columnKeyMeta == nil {
		return nil, perr.Errorf(perr.ErrUnsupported, "unsupported column crypto metadata")
	}
	if key, ok := pr.lookupColumnKey(columnKeyMeta.GetPathInSchema()); ok {
		return key, nil
	}
	if pr.keyRetriever == nil {
		return nil, nil
	}
	key, err := pr.retrieveKeyFromMetadata(ctx, columnKeyMeta.GetKeyMetadata())
	if err != nil {
		// A retriever can have its own deadline. Defer its error until
		// the column is read unless the operation itself was canceled.
		return nil, ctx.Err()
	}
	return key, nil
}
