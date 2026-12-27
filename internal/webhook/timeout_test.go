package webhook_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
)

type deadlineWriter struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *deadlineWriter) SetReadDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(buf []byte) (int, error) { return f(buf) }

func TestDeliveryBodyDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		start := time.Now()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", http.NoBody)
		r.Body = io.NopCloser(readFunc(func([]byte) (int, error) {
			if budget := w.deadline.Sub(start); budget <= 0 || budget >= 10*time.Second {
				t.Errorf("body read deadline gives budget %s; want 0 < budget < 10s", budget)
			} else {
				time.Sleep(budget)
			}
			return 0, os.ErrDeadlineExceeded
		}))
		h := webhook.New(secret, filter.New(nil, true), nil, metrics.New(prometheus.NewRegistry()))
		h.ServeHTTP(w, r)
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("status %d, want %d for a timed-out body", w.Code, http.StatusServiceUnavailable)
		}
	})
}

func TestDeliveryDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const body = `{"action":"added","installation":{"id":23},"repositories_added":[{"id":1,"full_name":"example-org/a"},{"id":2,"full_name":"example-org/b"}]}`
		var queued []string
		h := webhook.New(secret, filter.New([]string{"example-org/*"}, true), func(ctx context.Context, name string) error {
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				queued = append(queued, name)
				return nil
			}
		}, metrics.New(prometheus.NewRegistry()))
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(body))
		r.Header.Set("X-GitHub-Event", "installation_repositories")
		r.Header.Set("X-Hub-Signature-256", sign(secret, body))
		w := httptest.NewRecorder()
		start := time.Now()
		h.ServeHTTP(w, r)
		if got := time.Since(start); got >= 10*time.Second {
			t.Errorf("delivery took %s, must respond before 10s", got)
		}
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("status %d, want %d for a partial enqueue", w.Code, http.StatusServiceUnavailable)
		}
		if len(queued) != 1 {
			t.Errorf("queued %q, want only the first repository", queued)
		}
	})
}
