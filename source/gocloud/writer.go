package gocloud

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"gocloud.dev/blob"

	"github.com/parquet-tools/parquet-go"
)

var (
	_ io.Writer             = (*Writer)(nil)
	_ parquet.WriterContext = (*Writer)(nil)
	_ io.Closer             = (*Writer)(nil)
	_ parquet.CloserContext = (*Writer)(nil)
)

// Writer streams writes to a GoCloud CDK blob object.
// The caller retains ownership of the underlying blob.Bucket.
type Writer struct {
	mu     sync.Mutex
	writer io.WriteCloser
	closed bool

	closeOnce sync.Once
	closeErr  error
}

// NewWriter creates a Writer for key in b using ctx.
func NewWriter(ctx context.Context, b *blob.Bucket, key string) (*Writer, error) {
	if ctx == nil {
		return nil, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b == nil {
		return nil, fmt.Errorf("bucket is nil")
	}
	if key == "" {
		return nil, fmt.Errorf("key is empty")
	}
	w, err := b.NewWriter(ctx, key, nil)
	if err != nil {
		return nil, fmt.Errorf("create blob writer %q: %w", key, err)
	}
	return &Writer{writer: w}, nil
}

// Write implements io.Writer.
func (w *Writer) Write(p []byte) (int, error) {
	return w.WriteContext(context.Background(), p)
}

// WriteContext writes p to the blob after checking ctx.
func (w *Writer) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		return 0, fmt.Errorf("context is nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if w.closed || w.writer == nil {
		return 0, fmt.Errorf("writer is closed")
	}
	return w.writer.Write(p)
}

// Close commits the blob upload. Repeated calls return the first result.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.closed = true
		if w.writer != nil {
			w.closeErr = w.writer.Close()
		}
	})
	return w.closeErr
}

// CloseContext commits the blob upload and reports both ctx.Err() and any close error.
func (w *Writer) CloseContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	return errors.Join(ctx.Err(), w.Close())
}
