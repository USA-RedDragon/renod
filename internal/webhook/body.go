package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// GitHub caps payloads at 25 MB.
	maxBody          = 25 << 20
	normalBody       = 512 << 10
	largeReadTimeout = 4 * time.Second
	signaturePrefix  = "sha256="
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

func signature(headers []string) ([sha256.Size]byte, bool) {
	var got [sha256.Size]byte
	if len(headers) != 1 {
		return got, false
	}
	text, ok := strings.CutPrefix(headers[0], signaturePrefix)
	if !ok || len(text) != hex.EncodedLen(len(got)) {
		return got, false
	}
	_, err := hex.Decode(got[:], []byte(text))
	return got, err == nil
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

func (h *Handler) readPayload(ctx context.Context, w http.ResponseWriter, r *http.Request, p *payload) bool {
	if r.ContentLength > maxBody {
		closeUnread(w, r)
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return false
	}
	got, ok := signature(r.Header.Values("X-Hub-Signature-256"))
	if !ok {
		closeUnread(w, r)
		h.rejectSignature(w)
		return false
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
		closeUnread(w, r)
		http.Error(w, "timed out waiting for the payload", http.StatusServiceUnavailable)
		return false
	}
	defer lease.release()
	body, ok := lease.read(ctx, w, r, h.largeBodies)
	if !ok {
		return false
	}
	mac := hmac.New(sha256.New, h.secret)
	mac.Write(body)
	var digest [sha256.Size]byte
	if !hmac.Equal(got[:], mac.Sum(digest[:0])) {
		h.rejectSignature(w)
		return false
	}
	if err := json.Unmarshal(body, p); err != nil {
		h.metrics.Deliveries.WithLabelValues(eventLabel(r.Header.Get("X-GitHub-Event")), resultInvalid).Inc()
		http.Error(w, "the payload is not JSON", http.StatusBadRequest)
		return false
	}
	return true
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

func (b *bodyLease) read(ctx context.Context, w http.ResponseWriter, r *http.Request, large bodySlots) ([]byte, bool) {
	if !setDeadline(ctx, w, r.ContentLength > normalBody) {
		closeUnread(w, r)
		http.Error(w, "cannot set payload read deadline", http.StatusServiceUnavailable)
		return nil, false
	}
	n, err := b.fill(ctx, w, r, large)
	if ctx.Err() == nil && n <= maxBody && errors.Is(err, io.EOF) && (r.ContentLength < 0 || int64(n) == r.ContentLength) {
		return b.buf[:n], true
	}
	closeUnread(w, r)
	switch {
	case ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded):
		http.Error(w, "timed out reading the payload", http.StatusServiceUnavailable)
	case n > maxBody:
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
	default:
		http.Error(w, "cannot read the payload", http.StatusBadRequest)
	}
	return nil, false
}
