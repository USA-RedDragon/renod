package github_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const (
	deliveryLimit = 25 << 20
	bodyPush      = `{"ref":"refs/heads/main",` + repo + `}`
)

func bodyHandler(m *metrics.Metrics) *webhook.Handler {
	return webhook.New(&github.Webhook{Secret: []byte(secret), Filter: filter.New([]string{ownerGlob}, true)}, func(context.Context, string) error { return nil }, m)
}

func TestRejectBeforeRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		sig    []string
		length int64
		want   int
	}{
		{"missing", nil, 1, http.StatusUnauthorized},
		{"duplicate", []string{sign(secret, bodyPush), sign(secret, bodyPush)}, int64(len(bodyPush)), http.StatusUnauthorized},
		{"short", []string{"sha256=ab"}, 1, http.StatusUnauthorized},
		{"not hex", []string{"sha256=" + strings.Repeat("z", 64)}, 1, http.StatusUnauthorized},
		{"wrong prefix", []string{"sha512=" + strings.Repeat("a", 64)}, 1, http.StatusUnauthorized},
		{"oversized", []string{sign(secret, bodyPush)}, deliveryLimit + 1, http.StatusRequestEntityTooLarge},
		{"oversized unsigned", nil, deliveryLimit + 1, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			m := metrics.New(reg)
			r := signedRequest(t.Context(), push, bodyPush)
			r.Header.Del(signatureHeader)
			for _, v := range tc.sig {
				r.Header.Add(signatureHeader, v)
			}
			r.ContentLength = tc.length
			r.Body = io.NopCloser(readFunc(func([]byte) (int, error) { t.Error("unexpected read"); return 0, io.EOF }))
			w := httptest.NewRecorder()
			bodyHandler(m).ServeHTTP(w, r)
			if w.Header().Get("Connection") != "close" {
				t.Error("HTTP/1 server may wait to drain unread body")
			}
			if w.Code != tc.want {
				t.Errorf("status %d, want %d", w.Code, tc.want)
			}
			if got := testutil.ToFloat64(m.SignatureFailures); (got == 1) != (tc.want == http.StatusUnauthorized) || testutil.CollectAndCount(m.Deliveries) != 0 {
				t.Errorf("signature failures %v or unexpected delivery", got)
			}
			var tooLarge float64
			if tc.want == http.StatusRequestEntityTooLarge {
				tooLarge = 1
			}
			requireRejections(t, reg, tooLarge, 0, 0)
		})
	}
}

func TestBodyBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		h := bodyHandler(metrics.New(reg))
		release := make(chan struct{})
		var reads atomic.Int32
		hold := func(ctx context.Context, size int64) *httptest.ResponseRecorder {
			r := signedRequest(ctx, push, bodyPush)
			r.ContentLength = size
			r.Body = io.NopCloser(readFunc(func([]byte) (int, error) { reads.Add(1); <-release; return 0, io.ErrUnexpectedEOF }))
			w := httptest.NewRecorder()
			go h.ServeHTTP(w, r)
			return w
		}
		first := hold(t.Context(), deliveryLimit)
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		second := hold(ctx, deliveryLimit)
		third := hold(t.Context(), deliveryLimit)
		synctest.Wait()
		if n := reads.Load(); n != 1 {
			t.Errorf("%d simultaneous large reads; want 1", n)
		}
		expectDelivery(t, h, push, bodyPush+strings.Repeat(" ", 300<<10), http.StatusAccepted)
		for range 9 {
			hold(t.Context(), 512<<10)
		}
		synctest.Wait()
		if n := reads.Load(); n != 9 {
			t.Errorf("%d simultaneous readers; want one large and eight normal", n)
		}
		for _, headers := range [][]string{nil, {"sha256=bad"}, {sign(secret, bodyPush), sign(secret, bodyPush)}} {
			r := signedRequest(t.Context(), push, bodyPush)
			r.Header[signatureHeader] = headers
			r.ContentLength = deliveryLimit
			w := httptest.NewRecorder()
			go h.ServeHTTP(w, r)
			synctest.Wait()
			if w.Code != http.StatusUnauthorized {
				t.Errorf("invalid signature waited for a slot: status %d", w.Code)
			}
		}
		cancel()
		synctest.Wait()
		if second.Code != http.StatusServiceUnavailable {
			t.Errorf("canceled waiter: status %d", second.Code)
		}
		time.Sleep(7 * time.Second)
		synctest.Wait()
		if third.Code != http.StatusServiceUnavailable {
			t.Errorf("expired waiter: status %d", third.Code)
		}
		requireRejections(t, reg, 0, 3, 0)
		close(release)
		synctest.Wait()
		if first.Code != http.StatusServiceUnavailable || reads.Load() != 9 {
			t.Errorf("expired reader: status %d, reads %d", first.Code, reads.Load())
		}
	})
}

func TestLargeSlotFreeDuringLookup(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		h := newHandler(filter.New([]string{ownerGlob}, true), func(context.Context, string) error { return nil }, metrics.New(prometheus.NewRegistry()), func(context.Context, int64) ([]github.Repository, error) {
			close(started)
			<-release
			return []github.Repository{{ID: 1, FullName: app}}, nil
		}, github.Webhook{})
		padding := strings.Repeat(" ", 512<<10)
		lookup := httptest.NewRecorder()
		go h.ServeHTTP(lookup, signedRequest(t.Context(), installationEvent, `{"action":"created",`+installed+`}`+padding))
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("installation lookup did not start")
		}
		other := httptest.NewRecorder()
		go h.ServeHTTP(other, signedRequest(t.Context(), push, bodyPush+padding))
		synctest.Wait()
		if other.Code != http.StatusAccepted {
			t.Errorf("large push blocked by lookup: status %d", other.Code)
		}
		close(release)
		synctest.Wait()
		if lookup.Code != http.StatusAccepted {
			t.Errorf("installation delivery: status %d", lookup.Code)
		}
	})
}

func TestTruncatedChunkedBody(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	h := bodyHandler(metrics.New(reg))
	r := signedRequest(t.Context(), push, bodyPush)
	r.ContentLength = -1
	r.Body = io.NopCloser(readFunc(func(p []byte) (int, error) { return copy(p, bodyPush), io.ErrUnexpectedEOF }))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Errorf("truncated chunked upload: status %d", w.Code)
	}
	requireRejections(t, reg, 0, 0, 1)
}

func TestBodyLengths(t *testing.T) {
	t.Parallel()
	h := bodyHandler(metrics.New(prometheus.NewRegistry()))
	for _, tc := range []struct {
		name   string
		length int64
		want   int
	}{
		{"short", int64(len(bodyPush)) + 1, http.StatusBadRequest},
		{"extra", int64(len(bodyPush)) - 1, http.StatusBadRequest},
		{"chunked", -1, http.StatusAccepted},
	} {
		r := signedRequest(t.Context(), push, bodyPush)
		r.ContentLength = tc.length
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("%s: status %d, want %d", tc.name, w.Code, tc.want)
		}
	}
}

func TestMaxBody(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	h := bodyHandler(metrics.New(reg))
	const lead = `{"commits":[{"message":"`
	const end = `"}],` + repo + `,"ref":"refs/heads/main"}`
	chunk := strings.Repeat("a", 32<<10)
	body := func(size int64) io.Reader {
		padding := size - int64(len(lead)+len(end))
		return io.MultiReader(strings.NewReader(lead), io.LimitReader(readFunc(func(p []byte) (int, error) { return copy(p, chunk), nil }), padding), strings.NewReader(end))
	}
	mac := hmac.New(sha256.New, []byte(secret))
	if _, err := io.Copy(mac, body(deliveryLimit)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		size, length int64
		want         int
	}{
		{deliveryLimit, deliveryLimit, http.StatusAccepted},
		{deliveryLimit + 1, -1, http.StatusRequestEntityTooLarge},
		{deliveryLimit, -1, http.StatusAccepted},
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, webhookPath, iotest.DataErrReader(body(tc.size)))
		r.ContentLength = tc.length
		r.Header.Set(eventHeader, push)
		r.Header.Set(signatureHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("size %d, length %d: status %d, want %d", tc.size, tc.length, w.Code, tc.want)
		}
	}
	requireRejections(t, reg, 1, 0, 0)
}
func TestSlowLargeDelivery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := bodyHandler(metrics.New(prometheus.NewRegistry()))
		slow := signedRequest(t.Context(), push, bodyPush)
		slow.ContentLength = deliveryLimit
		w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		slow.Body = io.NopCloser(readFunc(func([]byte) (int, error) { time.Sleep(time.Until(w.deadline)); return 0, os.ErrDeadlineExceeded }))
		start := time.Now()
		go h.ServeHTTP(w, slow)
		synctest.Wait()
		expectDelivery(t, h, push, bodyPush+strings.Repeat(" ", 512<<10), http.StatusAccepted)
		synctest.Wait()
		if elapsed := time.Since(start); elapsed != 4*time.Second || w.Code != http.StatusServiceUnavailable {
			t.Errorf("slow upload: elapsed %s status %d", elapsed, w.Code)
		}
	})
}

func TestChunkedPromotion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := bodyHandler(metrics.New(prometheus.NewRegistry()))
		release := make(chan struct{})
		large := signedRequest(t.Context(), push, bodyPush)
		large.ContentLength = deliveryLimit
		large.Body = io.NopCloser(readFunc(func([]byte) (int, error) { <-release; return 0, io.ErrUnexpectedEOF }))
		go h.ServeHTTP(httptest.NewRecorder(), large)
		synctest.Wait()
		var total atomic.Int64
		run := func(body string) []*httptest.ResponseRecorder {
			responses := make([]*httptest.ResponseRecorder, 16)
			for i := range responses {
				r := signedRequest(t.Context(), push, body)
				r.ContentLength = -1
				reader := r.Body
				r.Body = io.NopCloser(readFunc(func(p []byte) (int, error) { n, err := reader.Read(p); total.Add(int64(n)); return n, err }))
				responses[i] = httptest.NewRecorder()
				go h.ServeHTTP(responses[i], r)
			}
			synctest.Wait()
			return responses
		}
		for _, w := range run(bodyPush) {
			if w.Code != http.StatusAccepted {
				t.Errorf("small chunked delivery blocked behind large: status %d", w.Code)
				break
			}
		}
		total.Store(0)
		responses := run(bodyPush + strings.Repeat(" ", 513<<10))
		if got, want := total.Load(), int64(8*((512<<10)+1)); got != want {
			t.Errorf("chunked prefixes: read %d bytes waiting to promote, want %d", got, want)
		}
		for _, w := range responses {
			if w.Code != http.StatusOK {
				t.Errorf("large chunked delivery completed before slot available: status %d", w.Code)
			}
		}
		close(release)
		synctest.Wait()
		for _, w := range responses {
			if w.Code != http.StatusAccepted {
				t.Errorf("promoted delivery: status %d", w.Code)
			}
		}
	})
}
