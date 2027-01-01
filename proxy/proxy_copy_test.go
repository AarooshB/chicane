package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResponseBufferPoolBoundsAndClearsBuffers(t *testing.T) {
	t.Parallel()

	pool := make(responseBufferPool, maxIdleResponseBuffers)
	buffers := make([][]byte, maxIdleResponseBuffers+1)
	for i := range buffers {
		buffers[i] = pool.Get()
		require.Len(t, buffers[i], responseCopyBufferSize)
		for j := range buffers[i] {
			buffers[i][j] = 0xff
		}
	}
	for _, buf := range buffers {
		pool.Put(buf)
	}
	require.Len(t, pool, maxIdleResponseBuffers)

	zeroes := make([]byte, responseCopyBufferSize)
	for range maxIdleResponseBuffers {
		buf := pool.Get()
		require.Equal(t, responseCopyBufferSize, cap(buf))
		require.True(t, bytes.Equal(zeroes, buf), "reused buffer contains previous response bytes")
	}
	require.Empty(t, pool)
}

type gatedCopyBody struct {
	*strings.Reader
	ctx     context.Context
	ready   chan<- struct{}
	release <-chan struct{}
}

func (b *gatedCopyBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if b.ready != nil {
		b.ready <- struct{}{}
		b.ready = nil
		select {
		case <-b.release:
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		}
	}
	return n, err
}

func TestStandaloneProxyConcurrentCopyIntegrity(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	payloads := map[string]string{
		"/catalog/first":  strings.Repeat("first\x00", 15_001),
		"/catalog/second": strings.Repeat("second\xff", 15_001),
	}

	ready := make(chan struct{}, len(payloads))
	release := make(chan struct{})
	handler := newPassthroughProxy(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := payloads[req.URL.Path]
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"application/octet-stream"}},
			ContentLength: int64(len(body)),
			Body: io.NopCloser(&gatedCopyBody{
				Reader:  strings.NewReader(body),
				ctx:     req.Context(),
				ready:   ready,
				release: release,
			}),
		}, nil
	}))

	recorders := make(map[string]*httptest.ResponseRecorder, len(payloads))
	for path := range payloads {
		writer := httptest.NewRecorder()
		recorders[path] = writer
		workers.Go(func() {
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "http://app.example.test"+path, nil)
			handler.ServeHTTP(writer, req)
		})
	}

	// Both readers have filled their first copy buffer before either can write it.
	for range payloads {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("both copies did not reach the first body chunk")
		}
	}
	close(release)
	workers.Wait()

	for path, payload := range payloads {
		writer := recorders[path]
		require.Equal(t, http.StatusOK, writer.Code)
		require.True(t, bytes.Equal(writer.Body.Bytes(), []byte(payload)), "response body mismatch for %s", path)
	}
}

type cancellableCopyBody struct {
	*strings.Reader
	ctx    context.Context
	closed chan struct{}
}

func (b *cancellableCopyBody) Read(p []byte) (int, error) {
	if b.Len() > 0 {
		return b.Reader.Read(p)
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *cancellableCopyBody) Close() error {
	close(b.closed)
	return nil
}

func TestStandaloneProxyCopyStreamsAndReturnsBufferOnCancellation(t *testing.T) {
	t.Parallel()

	const chunk = "data: streaming\n\n"
	bodyClosed := make(chan struct{})
	handler := newPassthroughProxy(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": {"text/event-stream"}},
			ContentLength: -1,
			Body:          &cancellableCopyBody{Reader: strings.NewReader(chunk), ctx: req.Context(), closed: bodyClosed},
		}, nil
	}))
	edge := httptest.NewServer(handler)
	defer edge.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, edge.URL+"/catalog/stream", nil)
	require.NoError(t, err)
	req.Host = "app.example.test"
	resp, err := edge.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	received := make([]byte, len(chunk))
	_, err = io.ReadFull(resp.Body, received)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, chunk, string(received))

	cancel()
	select {
	case <-bodyClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream body stayed open after client cancellation")
	}
	pool, ok := handler.proxy.BufferPool.(responseBufferPool)
	require.True(t, ok)
	require.Len(t, pool, 1, "canceled response should return its copy buffer")
}
