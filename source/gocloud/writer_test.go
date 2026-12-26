package gocloud

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"gocloud.dev/blob/memblob"
)

type countingWriteCloser struct {
	writes   atomic.Int64
	closes   atomic.Int64
	closeErr error
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (c *countingWriteCloser) Write(p []byte) (int, error) {
	c.writes.Add(1)
	if c.entered != nil {
		c.once.Do(func() { close(c.entered) })
		<-c.release
	}
	return len(p), nil
}

func (c *countingWriteCloser) Close() error {
	c.closes.Add(1)
	return c.closeErr
}

type hookContext struct {
	context.Context
	onFirstErr func()
	once       sync.Once
}

func (c *hookContext) Err() error {
	err := c.Context.Err()
	c.once.Do(c.onFirstErr)
	return err
}

func TestWriter(t *testing.T) {
	ctx := context.Background()
	b := memblob.OpenBucket(nil)
	defer func() { require.NoError(t, b.Close()) }()

	var nilCtx context.Context
	_, err := NewWriter(nilCtx, b, "out.parquet")
	require.ErrorContains(t, err, "context is nil")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = NewWriter(canceled, b, "out.parquet")
	require.ErrorIs(t, err, context.Canceled)

	_, err = NewWriter(ctx, nil, "out.parquet")
	require.ErrorContains(t, err, "bucket is nil")

	_, err = NewWriter(ctx, b, "")
	require.ErrorContains(t, err, "key is empty")

	w, err := NewWriter(ctx, b, "out.parquet")
	require.NoError(t, err)

	_, err = w.WriteContext(nilCtx, []byte("a"))
	require.ErrorContains(t, err, "context is nil")
	_, err = w.WriteContext(canceled, []byte("a"))
	require.ErrorIs(t, err, context.Canceled)

	n, err := w.Write([]byte("hello "))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	n, err = w.WriteContext(ctx, []byte("world"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.ErrorContains(t, w.CloseContext(nilCtx), "context is nil")
	require.NoError(t, w.CloseContext(ctx))
	require.NoError(t, w.Close()) // idempotent

	_, err = w.Write([]byte("after"))
	require.ErrorContains(t, err, "writer is closed")

	got, err := b.ReadAll(ctx, "out.parquet")
	require.NoError(t, err)
	require.Equal(t, "hello world", string(got))

	// Concurrent Close calls invoke the underlying writer once and return the same error.
	wantErr := errors.New("close failed")
	fake := &countingWriteCloser{closeErr: wantErr}
	wCount := &Writer{writer: fake}
	const callers = 4
	start := make(chan struct{})
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			errs[idx] = wCount.Close()
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_, _ = wCount.WriteContext(ctx, []byte("race"))
	}()
	close(start)
	wg.Wait()
	require.Equal(t, int64(1), fake.closes.Load())
	for _, closeErr := range errs {
		require.ErrorIs(t, closeErr, wantErr)
	}
	require.ErrorIs(t, wCount.Close(), wantErr)
	require.Equal(t, int64(1), fake.closes.Load())

	// A write canceled while waiting for the mutex must not write once the lock is released.
	blockFake := &countingWriteCloser{entered: make(chan struct{}), release: make(chan struct{})}
	wBlock := &Writer{writer: blockFake}
	firstDone := make(chan error, 1)
	go func() {
		_, err := wBlock.WriteContext(ctx, []byte("first"))
		firstDone <- err
	}()
	<-blockFake.entered
	waitCtx, cancelWait := context.WithCancel(ctx)
	passedFirstCheck := make(chan struct{})
	hCtx := &hookContext{Context: waitCtx, onFirstErr: func() { close(passedFirstCheck) }}
	secondDone := make(chan error, 1)
	go func() {
		_, err := wBlock.WriteContext(hCtx, []byte("second"))
		secondDone <- err
	}()
	<-passedFirstCheck
	cancelWait()
	close(blockFake.release)
	require.NoError(t, <-firstDone)
	require.ErrorIs(t, <-secondDone, context.Canceled)
	require.Equal(t, int64(1), blockFake.writes.Load())

	// A canceled blob writer caches its Close error across concurrent callers.
	cancelCtx, cancelWrite := context.WithCancel(ctx)
	wFail, err := NewWriter(cancelCtx, b, "canceled.parquet")
	require.NoError(t, err)
	cancelWrite()
	startFail := make(chan struct{})
	failErrs := make([]error, callers)
	for i := range callers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startFail
			failErrs[idx] = wFail.Close()
		}(i)
	}
	close(startFail)
	wg.Wait()
	require.Error(t, failErrs[0])
	for _, closeErr := range failErrs[1:] {
		require.Equal(t, failErrs[0], closeErr)
	}
}
