package github_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

func primaryLimitResponse(reset time.Time) *http.Response {
	w := httptest.NewRecorder()
	w.Header().Set("X-RateLimit-Remaining", "0")
	w.Header().Set("X-RateLimit-Reset", fmt.Sprint(reset.Unix()))
	w.WriteHeader(http.StatusForbidden)
	return w.Result()
}

func TestPrimaryRevocationQuotaIsIsolated(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		credentials := pendingExamples(3)
		limited, healthy, queued := credentials[0], credentials[1], credentials[2]
		store := &releaseStore{entries: []vcs.Credential{limited, queued}}
		var limitedCalls, otherCalls atomic.Int32
		start := time.Now()
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			switch r.Header.Get("Authorization") {
			case "Bearer " + limited.Value:
				limitedCalls.Add(1)
				if time.Since(start) < time.Hour {
					return primaryLimitResponse(start.Add(time.Hour)), nil
				}
			case "Bearer " + healthy.Value, "Bearer " + queued.Value:
				otherCalls.Add(1)
			default:
				t.Error("unexpected credential")
			}
			return revocationResponse(http.StatusNoContent), nil
		})})
		c.SetReleaseStore(store)
		var status *github.StatusError
		if err := c.Release(t.Context(), limited); !errors.As(err, &status) || status.Status != http.StatusForbidden {
			t.Fatalf("expected primary quota failure, got %v", err)
		}
		if err := c.Release(t.Context(), healthy); err != nil {
			t.Errorf("primary quota blocked an unrelated installation's direct release: %v", err)
		}
		c.RetryRevocations(t.Context())
		if limitedCalls.Load() != 1 || otherCalls.Load() != 2 || !slices.Equal(store.entries, []vcs.Credential{limited}) || time.Since(start) != 0 {
			t.Fatalf("limited requests=%d, unrelated requests=%d, pending=%d, elapsed=%s", limitedCalls.Load(), otherCalls.Load(), len(store.entries), time.Since(start))
		}
		time.Sleep(5 * time.Minute)
		c.RetryRevocations(t.Context())
		if limitedCalls.Load() != 2 || len(store.entries) != 1 {
			t.Fatal("primary pause exceeded the cap or discarded a still-limited token")
		}
	})
}

func TestPrimaryCooldownDoesNotBlockRetryRotation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		credentials := pendingExamples(25)
		healthy := credentials[len(credentials)-1]
		store := &releaseStore{entries: credentials}
		var limitedCalls atomic.Int32
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") == "Bearer "+healthy.Value {
				return revocationResponse(http.StatusNoContent), nil
			}
			limitedCalls.Add(1)
			return primaryLimitResponse(time.Now().Add(time.Minute)), nil
		})})
		c.SetReleaseStore(store)
		for _, credential := range credentials[:len(credentials)-1] {
			if err := c.Release(t.Context(), credential); err == nil {
				t.Fatal("expected primary quota failure")
			}
		}
		c.RetryRevocations(t.Context())
		c.RetryRevocations(t.Context())
		if slices.Contains(store.entries, healthy) || limitedCalls.Load() != 24 || len(store.entries) != 24 {
			t.Fatalf("paused credentials blocked the next batch: %d limited requests, %d pending", limitedCalls.Load(), len(store.entries))
		}
	})
}

func TestShutdownPersistsPausedRevocation(t *testing.T) {
	t.Parallel()
	for _, primary := range []bool{true, false} {
		t.Run(fmt.Sprintf("primary=%t", primary), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := &releaseStore{unavailable: true}
				credential := pendingExamples(1)[0]
				var calls atomic.Int32
				c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
					calls.Add(1)
					if primary {
						return primaryLimitResponse(time.Now().Add(time.Minute)), nil
					}
					return revocationResponse(http.StatusTooManyRequests), nil
				})})
				c.SetReleaseStore(store)
				c.Discard(t.Context(), credential)
				synctest.Wait()
				store.unavailable = false
				start := time.Now()
				c.Drain(t.Context())
				if !slices.Equal(store.entries, []vcs.Credential{credential}) || calls.Load() != 1 || time.Since(start) != 0 {
					t.Fatalf("drain made %d DELETEs, saved %d records, elapsed %s", calls.Load(), len(store.entries), time.Since(start))
				}
			})
		})
	}
}
