package github_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

func pendingExamples(n int) []vcs.Credential {
	entries := make([]vcs.Credential, n)
	for i := range entries {
		entries[i] = vcs.Credential{Value: fmt.Sprintf("example-%02d", i), ExpiresBy: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}
	}
	return entries
}

func revocationResponse(status int) *http.Response {
	w := httptest.NewRecorder()
	w.WriteHeader(status)
	return w.Result()
}

func TestOneStuckRevocationDoesNotBlockHealthyTokens(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		examples := pendingExamples(21)
		store := &releaseStore{entries: examples}
		stuck := examples[0]
		var active atomic.Int32
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if n := active.Add(1); n > 8 {
				t.Errorf("%d concurrent revocations exceeds the worker bound", n)
			}
			defer active.Add(-1)
			if r.Header.Get("Authorization") == "Bearer "+stuck.Value {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			select {
			case <-time.After(1100 * time.Millisecond):
				return revocationResponse(http.StatusNoContent), nil
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		})})
		c.SetReleaseStore(store)
		c.RetryRevocations(t.Context())
		if len(store.entries) != 1 || store.entries[0] != stuck {
			t.Errorf("retained %d credentials; want only the stuck one", len(store.entries))
		}
	})
}

func TestSlowRevocationsRotateAcrossPasses(t *testing.T) {
	t.Parallel()
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprintf("mixed=%t", mixed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				examples := pendingExamples(65)
				store := &releaseStore{entries: examples}
				var mu sync.Mutex
				counts := make(map[string]int)
				c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
					token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					mu.Lock()
					counts[token]++
					mu.Unlock()
					if mixed && strings.HasSuffix(token, "1") {
						return revocationResponse(http.StatusNoContent), nil
					}
					<-r.Context().Done()
					return nil, r.Context().Err()
				})})
				c.SetReleaseStore(store)
				start := time.Now()
				c.RetryRevocations(t.Context())
				if len(counts) == 0 || len(counts) >= len(examples) || time.Since(start) > 8*time.Second {
					t.Fatalf("first pass attempted %d entries in %v; want a bounded subset", len(counts), time.Since(start))
				}
				for range 3 {
					c.RetryRevocations(t.Context())
				}
				if len(counts) != len(examples) {
					t.Errorf("only %d of %d credentials got an attempt", len(counts), len(examples))
				}
				want := len(examples)
				if mixed {
					want -= 7
				}
				if len(store.entries) != want {
					t.Errorf("retained %d credentials, want %d", len(store.entries), want)
				}
			})
		})
	}
}

func TestDrainAttemptsOwnRecentDiscardBeforeSharedBacklog(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		examples := pendingExamples(48)
		store := &releaseStore{entries: slices.Clone(examples[:40])}
		const recent = "example-recent"
		var calls atomic.Int32
		preparing := true
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") == "Bearer "+recent {
				calls.Add(1)
				return revocationResponse(http.StatusNoContent), nil
			}
			if preparing {
				return revocationResponse(http.StatusServiceUnavailable), nil
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c.Discard(ctx, vcs.Credential{Value: recent, ExpiresBy: time.Now().Add(59 * time.Minute).UTC().Format(time.RFC3339Nano)})
		for _, cred := range examples[40:] {
			c.Discard(t.Context(), cred)
		}
		synctest.Wait()
		preparing = false
		if calls.Load() != 0 || len(store.entries) != len(examples)+1 {
			t.Fatal("expected an unattempted discard that had already reached the store")
		}
		start := time.Now()
		c.Drain(t.Context())
		if calls.Load() != 1 || len(store.entries) != len(examples) || time.Since(start) > 2*time.Second {
			t.Errorf("recent discard contacted %d times, %d entries retained in %v", calls.Load(), len(store.entries), time.Since(start))
		}
	})
}

func TestDrainInterruptsLeaderRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		original := pendingExamples(1)[0]
		store := &releaseStore{unavailable: true}
		var calls atomic.Int32
		firstFinished := make(chan struct{})
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				defer close(firstFinished)
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return revocationResponse(http.StatusNoContent), nil
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c.Discard(ctx, original)
		synctest.Wait()
		if len(store.entries) != 0 {
			t.Fatal("fixture did not fail the discard write")
		}
		store.unavailable = false
		term, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.RunRevocations(term)
		}()
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal("leader did not enter the first revocation")
		}
		start := time.Now()
		c.Drain(t.Context())
		select {
		case <-firstFinished:
		default:
			t.Error("drain returned with the previous leader retry still in flight")
		}
		if calls.Load() != 2 || time.Since(start) != 0 || len(store.entries) != 0 {
			t.Errorf("expected immediate takeover of local credential, got %d requests in %v with %d store entries", calls.Load(), time.Since(start), len(store.entries))
		}
		stop()
		<-done
	})
}

func TestRevocationCooldown(t *testing.T) {
	t.Parallel()
	const primaryReset = "reset"
	for _, tc := range []struct {
		name string
		code int
		wait time.Duration
	}{
		{name: "retry-after", code: http.StatusTooManyRequests, wait: 30 * time.Second},
		{name: primaryReset, code: http.StatusForbidden, wait: 45 * time.Second},
		{name: "secondary", code: http.StatusForbidden, wait: time.Minute},
		{name: "huge-retry-after", code: http.StatusTooManyRequests, wait: 5 * time.Minute},
		{name: "invalid-retry-after", code: http.StatusTooManyRequests, wait: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				examples := pendingExamples(2)
				store := &releaseStore{entries: examples[:1]}
				var calls atomic.Int32
				c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
					if calls.Add(1) != 1 {
						return revocationResponse(http.StatusNoContent), nil
					}
					w := httptest.NewRecorder()
					switch tc.name {
					case "retry-after":
						w.Header().Set("Retry-After", "30")
						w.Header().Set("X-RateLimit-Remaining", "200")
						w.Header().Set("X-RateLimit-Reset", fmt.Sprint(time.Now().Add(time.Hour).Unix()))
					case "huge-retry-after":
						w.Header().Set("Retry-After", "86400000")
					case "invalid-retry-after":
						w.Header().Set("Retry-After", "unavailable")
					case primaryReset:
						w.Header().Set("X-RateLimit-Remaining", "0")
						w.Header().Set("X-RateLimit-Reset", fmt.Sprint(time.Now().Add(tc.wait).Unix()))
					}
					w.WriteHeader(tc.code)
					if tc.name == "secondary" {
						fmt.Fprint(w, `{"message":"You have exceeded a secondary rate limit"}`)
					}
					return w.Result(), nil
				})})
				c.SetReleaseStore(store)
				c.RetryRevocations(t.Context())
				time.Sleep(tc.wait - time.Millisecond)
				paused := examples[1]
				if tc.name == primaryReset {
					paused = examples[0]
				}
				var status *github.StatusError
				if err := c.Release(t.Context(), paused); !errors.As(err, &status) || status.Status != tc.code {
					t.Error("paused direct release did not return the rate-limit failure")
				}
				c.RetryRevocations(t.Context())
				if calls.Load() != 1 || len(store.entries) != 1 {
					t.Fatalf("during cooldown got %d requests and %d retained credentials", calls.Load(), len(store.entries))
				}
				time.Sleep(time.Millisecond)
				if err := c.Release(t.Context(), examples[1]); err != nil {
					t.Fatal("direct release did not resume after cooldown")
				}
				c.RetryRevocations(t.Context())
				if calls.Load() != 3 || len(store.entries) != 0 {
					t.Errorf("after cooldown got %d requests and %d retained credentials", calls.Load(), len(store.entries))
				}
			})
		})
	}
}
