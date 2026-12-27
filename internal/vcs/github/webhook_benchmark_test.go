package github_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

type benchmarkResponse struct {
	header http.Header
	status int
}

func (w *benchmarkResponse) Header() http.Header           { return w.header }
func (w *benchmarkResponse) WriteHeader(status int)        { w.status = status }
func (w *benchmarkResponse) Write(p []byte) (int, error)   { return len(p), nil }
func (*benchmarkResponse) SetReadDeadline(time.Time) error { return nil }

func BenchmarkWebhookBody(b *testing.B) {
	for _, tc := range []struct {
		name   string
		length int64
		status int
	}{
		{"accepted", int64(len(bodyPush)), http.StatusAccepted},
		{"oversized", deliveryLimit + 1, http.StatusRequestEntityTooLarge},
	} {
		b.Run(tc.name, func(b *testing.B) {
			h := bodyHandler(metrics.New(prometheus.NewRegistry()))
			r := signedRequest(b.Context(), push, bodyPush)
			reader := strings.NewReader(bodyPush)
			r.Body = io.NopCloser(reader)
			r.ContentLength = tc.length
			w := &benchmarkResponse{header: make(http.Header)}
			b.ReportAllocs()
			for b.Loop() {
				reader.Reset(bodyPush)
				clear(w.header)
				h.ServeHTTP(w, r)
			}
			if w.status != tc.status {
				b.Fatalf("status %d, want %d", w.status, tc.status)
			}
		})
	}
}
