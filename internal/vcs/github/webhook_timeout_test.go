package github_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	webhookDurationMetric   = "renovate_server_webhook_duration_seconds"
	webhookRejectionsMetric = "renovate_server_webhook_rejections_total"
	reasonTimeout           = "timeout"
	reasonTooLarge          = "too_large"
	reasonUnreadable        = "unreadable_body"
)

func requireRejections(t *testing.T, reg *prometheus.Registry, tooLarge, timeout, unreadable float64) {
	t.Helper()
	for reason, want := range map[string]float64{reasonTooLarge: tooLarge, reasonTimeout: timeout, reasonUnreadable: unreadable} {
		requireCounter(t, reg, webhookRejectionsMetric, map[string]string{"reason": reason}, want)
	}
}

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
		r := signedRequest(t.Context(), push, bodyPush)
		r.Body = io.NopCloser(readFunc(func([]byte) (int, error) {
			if budget := w.deadline.Sub(start); budget <= 0 || budget >= 10*time.Second {
				t.Errorf("body read deadline gives budget %s; want 0 < budget < 10s", budget)
			} else {
				time.Sleep(budget)
			}
			return 0, os.ErrDeadlineExceeded
		}))
		reg := prometheus.NewRegistry()
		h := newHandler(filter.New(nil, true), nil, metrics.New(reg), nil, github.Webhook{})
		h.ServeHTTP(w, r)
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("status %d, want %d for a timed-out body", w.Code, http.StatusServiceUnavailable)
		}
		requireRejections(t, reg, 0, 1, 0)
	})
}

func TestDeliveryDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const body = `{"action":"added","installation":{"id":23},"repositories_added":[{"id":1,"full_name":"example-org/a"},{"id":2,"full_name":"example-org/b"}]}`
		var queued []string
		h := newHandler(filter.New([]string{ownerGlob}, true), func(ctx context.Context, name string) error {
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				queued = append(queued, name)
				return nil
			}
		}, metrics.New(prometheus.NewRegistry()), func(context.Context, int64) ([]github.Repository, error) {
			return []github.Repository{{ID: 1, FullName: repoA}, {ID: 2, FullName: "example-org/b"}}, nil
		}, github.Webhook{})
		r := signedRequest(t.Context(), "installation_repositories", body)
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

func TestDeliveryDuration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		h := newHandler(filter.New([]string{ownerGlob}, true), func(context.Context, string) error {
			time.Sleep(2 * time.Second)
			return nil
		}, metrics.New(reg), nil, github.Webhook{})
		expectDelivery(t, h, push, bodyPush, http.StatusAccepted)
		r := signedRequest(t.Context(), push, bodyPush)
		r.Header.Del(signatureHeader)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("unsigned delivery status %d", w.Code)
		}
		got := metricSample(t, reg, webhookDurationMetric, nil).GetHistogram()
		if got.GetSampleCount() != 2 || got.GetSampleSum() != 2 {
			t.Errorf("duration count %d, sum %g seconds; want 2, 2", got.GetSampleCount(), got.GetSampleSum())
		}
	})
}
