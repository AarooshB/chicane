package proxy

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/manifold-security/chicane/processor"
	"github.com/stretchr/testify/require"
)

func newPassthroughProxy(t testing.TB, transport http.RoundTripper) *Handler {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	router, err := processor.NewRouter([]*processor.PolicySubset{testPolicy(t)}, logger, processor.Options{Mode: processor.ModeShadow})
	require.NoError(t, err)
	t.Cleanup(func() { _ = router.Close() })
	upstream := &url.URL{Scheme: "http", Host: "origin.example.test"}
	handler, err := NewHandler(router, upstream, logger, Options{Transport: transport})
	require.NoError(t, err)
	return handler
}

type countingResponseWriter struct {
	header http.Header
	status int
	bytes  int
}

func (w *countingResponseWriter) Header() http.Header { return w.header }

func (w *countingResponseWriter) WriteHeader(code int) { w.status = code }

func (w *countingResponseWriter) Write(p []byte) (int, error) {
	w.bytes += len(p)
	return len(p), nil
}

func BenchmarkStandaloneProxyPassthrough(b *testing.B) {
	for _, tt := range []struct {
		name     string
		size     int
		parallel bool
	}{
		{name: "Tiny", size: 128},
		{name: "Typical", size: 16 << 10},
		{name: "Large", size: 1 << 20},
		{name: "ParallelTypical", size: 16 << 10, parallel: true},
	} {
		b.Run(tt.name, func(b *testing.B) {
			body := bytes.Repeat([]byte("x"), tt.size)
			handler := newPassthroughProxy(b, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        http.Header{"Content-Type": {"application/octet-stream"}},
					Body:          io.NopCloser(bytes.NewReader(body)),
					ContentLength: int64(len(body)),
				}, nil
			}))
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))

			newRequest := func() *http.Request {
				return httptest.NewRequestWithContext(b.Context(), http.MethodGet, "http://app.example.test/catalog", nil)
			}
			serve := func(w *countingResponseWriter, req *http.Request) error {
				clear(w.header)
				w.status = 0
				w.bytes = 0
				handler.ServeHTTP(w, req)
				if w.status != http.StatusOK || w.bytes != len(body) {
					return fmt.Errorf("status %d, copied %d bytes, want %d and %d bytes", w.status, w.bytes, http.StatusOK, len(body))
				}
				return nil
			}

			if tt.parallel {
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					w := &countingResponseWriter{header: make(http.Header)}
					req := newRequest()
					for pb.Next() {
						if err := serve(w, req); err != nil {
							b.Error(err)
							return
						}
					}
				})
				return
			}

			w := &countingResponseWriter{header: make(http.Header)}
			req := newRequest()
			for b.Loop() {
				if err := serve(w, req); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
