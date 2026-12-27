// Package webhook receives authenticated webhook deliveries and queues runs.
package webhook

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	deliveryTimeout  = 7 * time.Second
	resultQueued     = "queued"
	resultIgnored    = "ignored"
	resultInvalid    = "invalid"
	resultFailed     = "failed"
	deliveryCanceled = "delivery canceled before all runs were queued"
)

// EnqueueFunc queues a run for the repository with the given owner/name.
type EnqueueFunc func(ctx context.Context, fullName string) error

// Handler is the webhook endpoint.
type Handler struct {
	timeout                   time.Duration
	normalBodies, largeBodies bodySlots
	decoder                   vcs.Decoder
	enqueue                   EnqueueFunc
	metrics                   *metrics.Metrics
	bodyTooLarge              prometheus.Counter
	bodyTimeout               prometheus.Counter
	bodyUnreadable            prometheus.Counter
}

// New returns a handler for the given delivery format.
func New(decoder vcs.Decoder, enqueue EnqueueFunc, m *metrics.Metrics) *Handler {
	return NewWithTimeout(decoder, enqueue, m, deliveryTimeout)
}

// NewWithTimeout caps the entire delivery, including body admission and queueing.
func NewWithTimeout(decoder vcs.Decoder, enqueue EnqueueFunc, m *metrics.Metrics, timeout time.Duration) *Handler {
	if timeout <= 0 {
		timeout = deliveryTimeout
	}
	return &Handler{
		timeout:        timeout,
		normalBodies:   newBodySlots(8),
		largeBodies:    newBodySlots(1),
		decoder:        decoder,
		enqueue:        enqueue,
		metrics:        m,
		bodyTooLarge:   m.WebhookRejections.WithLabelValues("too_large"),
		bodyTimeout:    m.WebhookRejections.WithLabelValues("timeout"),
		bodyUnreadable: m.WebhookRejections.WithLabelValues("unreadable_body"),
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { h.metrics.WebhookDuration.Observe(time.Since(start).Seconds()) }()
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	delivery, event, ok := h.readPayload(ctx, w, r)
	if !ok {
		return
	}
	repos, err := delivery.Repositories(ctx)
	count := func(result string) { h.metrics.Deliveries.WithLabelValues(event, result).Inc() }
	if err != nil {
		var invalid vcs.InvalidError
		var unavailable vcs.UnavailableError
		var upstream vcs.UpstreamError
		switch {
		case errors.As(err, &invalid):
			count(resultInvalid)
			http.Error(w, invalid.Error(), http.StatusBadRequest)
		case errors.As(err, &unavailable):
			count(resultFailed)
			http.Error(w, unavailable.Error(), http.StatusServiceUnavailable)
		case errors.As(err, &upstream):
			count(resultFailed)
			if ctx.Err() != nil {
				http.Error(w, deliveryCanceled, http.StatusServiceUnavailable)
			} else {
				http.Error(w, upstream.Error(), http.StatusBadGateway)
			}
		default:
			count(resultFailed)
			http.Error(w, "cannot process delivery", http.StatusInternalServerError)
		}
		return
	}
	h.enqueueAll(ctx, w, event, repos, count)
}

func (h *Handler) enqueueAll(ctx context.Context, w http.ResponseWriter, event string, repos []string, count func(string)) {
	queued, failed := 0, 0
	for _, repo := range repos {
		if ctx.Err() != nil {
			break
		}
		if err := h.enqueue(ctx, repo); err != nil {
			slog.Error("Failed to queue a run", "repository", repo, "event", event, "error", err)
			failed++
			continue
		}
		queued++
	}
	switch {
	case ctx.Err() != nil:
		count(resultFailed)
		http.Error(w, deliveryCanceled, http.StatusServiceUnavailable)
	case failed > 0:
		count(resultFailed)
		http.Error(w, "failed to queue a run", http.StatusInternalServerError)
	case queued > 0:
		count(resultQueued)
		w.WriteHeader(http.StatusAccepted)
	default:
		count(resultIgnored)
		w.WriteHeader(http.StatusNoContent)
	}
}
