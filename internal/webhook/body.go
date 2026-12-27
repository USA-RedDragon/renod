package webhook

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	maxBody          = 25 << 20
	normalBody       = 512 << 10
	largeReadTimeout = 4 * time.Second
)

type bodySlots struct {
	active  chan struct{}
	handoff chan []byte
}

func newBodySlots(n int) bodySlots {
	return bodySlots{active: make(chan struct{}, n), handoff: make(chan []byte)}
}

func (s bodySlots) acquire(ctx context.Context, size int64) []byte {
	var buf []byte
	select {
	case s.active <- struct{}{}:
	case buf = <-s.handoff:
	case <-ctx.Done():
		return nil
	}
	if ctx.Err() != nil {
		s.release(buf)
		return nil
	}
	if int64(cap(buf)) < size {
		return make([]byte, size)
	}
	return buf[:size]
}

func (s bodySlots) release(buf []byte) {
	// Transfer the slot and its buffer directly to a waiter, never retain it at idle.
	select {
	case s.handoff <- buf:
	default:
		<-s.active
	}
}

func (h *Handler) rejectSignature(w http.ResponseWriter) {
	h.metrics.SignatureFailures.Inc()
	slog.Warn("Rejected a webhook delivery with a missing or wrong signature")
	http.Error(w, "invalid signature", http.StatusUnauthorized)
}

func closeUnread(w http.ResponseWriter, r *http.Request) {
	// Otherwise net/http may wait to drain a slow HTTP/1 body before sending the error.
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
}

type bodyLease struct {
	slots bodySlots
	buf   []byte
}

func (b *bodyLease) release() { b.slots.release(b.buf) }

func (b *bodyLease) grow(ctx context.Context, w http.ResponseWriter, large bodySlots) bool {
	if len(b.buf) <= normalBody {
		if cap(b.buf) > normalBody {
			b.buf = b.buf[:normalBody+1]
		} else {
			buf := make([]byte, normalBody+1)
			copy(buf, b.buf)
			b.buf = buf
		}
		return true
	}

	// Keep the prefix charged to its normal slot until the large slot owns a copy.
	buf := large.acquire(ctx, maxBody+1)
	if buf == nil {
		return false
	}
	copy(buf, b.buf)
	b.release()
	b.slots = large
	b.buf = buf
	return setDeadline(ctx, w, true)
}

func (h *Handler) readPayload(ctx context.Context, w http.ResponseWriter, r *http.Request) (vcs.Delivery, string, bool) {
	if r.ContentLength > maxBody {
		h.bodyTooLarge.Inc()
		closeUnread(w, r)
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return nil, "", false
	}
	delivery, ok := h.decoder.Preflight(r.Header)
	if !ok {
		closeUnread(w, r)
		h.rejectSignature(w)
		return nil, "", false
	}
	slots := h.normalBodies
	size := r.ContentLength
	switch {
	case size < 0:
		size = 8 << 10
	case size > normalBody:
		slots = h.largeBodies
	}
	lease := bodyLease{slots: slots, buf: slots.acquire(ctx, size+1)}
	if lease.buf == nil {
		h.bodyTimeout.Inc()
		closeUnread(w, r)
		http.Error(w, "timed out waiting for the payload", http.StatusServiceUnavailable)
		return nil, "", false
	}
	defer lease.release()
	body, ok := h.readBody(ctx, w, r, &lease)
	if !ok {
		return nil, "", false
	}
	event, err := delivery.Decode(body)
	if errors.Is(err, vcs.ErrSignature) {
		h.rejectSignature(w)
		return nil, "", false
	}
	if err != nil {
		h.metrics.Deliveries.WithLabelValues(event, resultInvalid).Inc()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, "", false
	}
	return delivery, event, true
}

func setDeadline(ctx context.Context, w http.ResponseWriter, large bool) bool {
	deadline, _ := ctx.Deadline()
	if limit := time.Now().Add(largeReadTimeout); large && limit.Before(deadline) {
		deadline = limit
	}
	err := http.NewResponseController(w).SetReadDeadline(deadline)
	return err == nil || errors.Is(err, http.ErrNotSupported)
}

func (b *bodyLease) fill(ctx context.Context, w http.ResponseWriter, r *http.Request, large bodySlots) (int, error) {
	n := 0
	for ctx.Err() == nil {
		count, err := r.Body.Read(b.buf[n:])
		n += count
		if err != nil || n > maxBody || (n == len(b.buf) && r.ContentLength >= 0) {
			return n, err
		}
		if n == len(b.buf) && !b.grow(ctx, w, large) {
			return n, os.ErrDeadlineExceeded
		}
	}
	return n, ctx.Err()
}

func (h *Handler) readBody(ctx context.Context, w http.ResponseWriter, r *http.Request, b *bodyLease) ([]byte, bool) {
	if !setDeadline(ctx, w, r.ContentLength > normalBody) {
		h.bodyUnreadable.Inc()
		closeUnread(w, r)
		http.Error(w, "cannot set payload read deadline", http.StatusServiceUnavailable)
		return nil, false
	}
	n, err := b.fill(ctx, w, r, h.largeBodies)
	if ctx.Err() == nil && n <= maxBody && errors.Is(err, io.EOF) && (r.ContentLength < 0 || int64(n) == r.ContentLength) {
		return b.buf[:n], true
	}
	closeUnread(w, r)
	switch {
	case ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded):
		h.bodyTimeout.Inc()
		http.Error(w, "timed out reading the payload", http.StatusServiceUnavailable)
	case n > maxBody:
		h.bodyTooLarge.Inc()
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
	default:
		h.bodyUnreadable.Inc()
		http.Error(w, "cannot read the payload", http.StatusBadRequest)
	}
	return nil, false
}
