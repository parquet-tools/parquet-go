package pio

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/parquet-tools/parquet-go/internal/perr"
)

type readerAtContext interface {
	ReadAtContext(ctx context.Context, p []byte, off int64) (int, error)
}

type writerContext interface {
	WriteContext(ctx context.Context, p []byte) (int, error)
}

type closerContext interface {
	CloseContext(ctx context.Context) error
}

// ReadAt reads len(p) bytes from r at off using ctx.
func ReadAt(ctx context.Context, r io.ReaderAt, p []byte, off int64) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	var n int
	var err error
	if rc, ok := r.(readerAtContext); ok {
		n, err = rc.ReadAtContext(ctx, p, off)
	} else {
		n, err = r.ReadAt(p, off)
	}
	if n == 0 && err == nil {
		err = io.ErrNoProgress // unlike io.Reader, io.ReaderAt must return an error with every short read
	}
	return n, sourceError(err, n == len(p))
}

// sourceError marks a failed read as the source's, so that a file is not blamed for it. Only io.EOF itself is the end of the source:
// network clients wrap it when a connection drops, which would otherwise look like a file that ends early.
func sourceError(err error, readAll bool) error {
	switch {
	case err == nil, err == io.EOF, errors.Is(err, perr.ErrExternal):
		return err
	case !errors.Is(err, io.EOF):
		return perr.Wrap(perr.ErrExternal, err)
	case readAll:
		return io.EOF
	default:
		return perr.Wrap(perr.ErrExternal, perr.EarlyEOF(err))
	}
}

// ReadFullAt reads exactly len(p) bytes from r starting at off using ctx.
func ReadFullAt(ctx context.Context, r io.ReaderAt, p []byte, off int64) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "reader is nil")
	}
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	var total int
	for total < len(p) {
		n, err := ReadAt(ctx, r, p[total:], off+int64(total))
		total += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				if total == len(p) {
					return total, nil
				}
				return total, io.ErrUnexpectedEOF
			}
			return total, err
		}
	}
	return total, nil
}

// Write writes p to w using ctx, preferring parquet.WriterContext when implemented.
func Write(ctx context.Context, w io.Writer, p []byte) (int, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	if w == nil {
		return 0, perr.Errorf(perr.ErrInvalidOption, "writer is nil")
	}
	if wc, ok := w.(writerContext); ok {
		return wc.WriteContext(ctx, p)
	}
	return w.Write(p)
}

// Close closes c while detaching cancellation from ctx, reporting both ctx.Err() and any close error.
func Close(ctx context.Context, c io.Closer) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	if c == nil {
		return ctx.Err()
	}
	var closeErr error
	if cc, ok := c.(closerContext); ok {
		closeErr = cc.CloseContext(context.WithoutCancel(ctx))
	} else {
		closeErr = c.Close()
	}
	return errors.Join(ctx.Err(), closeErr)
}

func contextError(ctx context.Context) error {
	if ctx == nil {
		return perr.Errorf(perr.ErrInvalidOption, "context is nil")
	}
	return ctx.Err()
}
