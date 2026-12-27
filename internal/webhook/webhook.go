// Package webhook receives authenticated webhook deliveries and queues runs.
package webhook

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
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

// Decoder checks delivery headers before the handler reserves a body slot.
type Decoder interface {
	Preflight(headers http.Header) (Delivery, bool)
}

// Delivery belongs to one request. Decode authenticates and parses the borrowed
// body without retaining it. Repositories may perform lookups after its release.
type Delivery interface {
	Decode(body []byte) (event string, err error)
	Repositories(ctx context.Context) ([]string, error)
}

// ErrSignature indicates an unauthenticated delivery; its event must not be counted.
var ErrSignature = errors.New("invalid signature")

// InvalidError is a public explanation of a malformed delivery.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

// UnavailableError is a public explanation of a temporary failure.
type UnavailableError string

func (e UnavailableError) Error() string { return string(e) }

// UpstreamError is a public explanation of a provider request failure.
type UpstreamError string

func (e UpstreamError) Error() string { return string(e) }

// Handler is the webhook endpoint.
type Handler struct {
	normalBodies, largeBodies bodySlots
	decoder                   Decoder
	enqueue                   EnqueueFunc
	metrics                   *metrics.Metrics
}

// New returns a handler for the given delivery format.
func New(decoder Decoder, enqueue EnqueueFunc, m *metrics.Metrics) *Handler {
	return &Handler{normalBodies: newBodySlots(8), largeBodies: newBodySlots(1), decoder: decoder, enqueue: enqueue, metrics: m}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), deliveryTimeout)
	defer cancel()
	delivery, event, ok := h.readPayload(ctx, w, r)
	if !ok {
		return
	}
	repos, err := delivery.Repositories(ctx)
	count := func(result string) { h.metrics.Deliveries.WithLabelValues(event, result).Inc() }
	if err != nil {
		var invalid InvalidError
		var unavailable UnavailableError
		var upstream UpstreamError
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
