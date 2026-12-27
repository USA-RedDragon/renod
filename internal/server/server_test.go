package server_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/server"
	"github.com/prometheus/client_golang/prometheus"
)

func TestRoutes(t *testing.T) {
	t.Parallel()
	webhook := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	s := server.New("[::]", 0, webhook, prometheus.NewRegistry())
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
	s.SetReady()
	check(http.MethodGet, "/readyz", http.StatusOK)
}
