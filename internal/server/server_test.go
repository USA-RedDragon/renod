package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/server"
	"github.com/prometheus/client_golang/prometheus"
)

func TestRoutes(t *testing.T) {
	t.Parallel()
	webhook := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	apiErr := context.DeadlineExceeded
	s := server.New("[::]", 0, webhook, prometheus.NewRegistry(), func(context.Context) error { return apiErr })
	check := func(method, path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, nil))
		if w.Code != want {
			t.Errorf("%s %s: status %d, want %d", method, path, w.Code, want)
		}
	}
	check(http.MethodPost, "/webhook", http.StatusAccepted)
	check(http.MethodGet, "/webhook", http.StatusMethodNotAllowed)
	check(http.MethodGet, "/", http.StatusNotFound)
	check(http.MethodGet, "/healthz", http.StatusOK)
	check(http.MethodGet, "/metrics", http.StatusOK)
	check(http.MethodGet, "/readyz", http.StatusServiceUnavailable)
	apiErr = nil
	check(http.MethodGet, "/readyz", http.StatusOK)
	apiErr = context.DeadlineExceeded
	check(http.MethodGet, "/readyz", http.StatusServiceUnavailable)
}
