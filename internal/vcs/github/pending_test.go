package github_test

import (
	"context"
	"errors"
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

type releaseStore struct {
	entries     []vcs.Credential
	unavailable bool
	readError   bool
	reads       atomic.Int32
}

func (s *releaseStore) PendingReleases(context.Context) ([]vcs.Credential, error) {
	s.reads.Add(1)
	if s.readError {
		return nil, errors.New("interrupted read")
	}
	return slices.Clone(s.entries), nil
}

func (s *releaseStore) UpdateReleases(ctx context.Context, add, remove []vcs.Credential) error {
	if s.unavailable {
		return errors.New("interrupted write")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.entries = slices.DeleteFunc(s.entries, func(c vcs.Credential) bool { return slices.Contains(remove, c) })
	for _, c := range add {
		if !slices.Contains(s.entries, c) {
			s.entries = append(s.entries, c)
		}
	}
	return nil
}

func TestIdleReleaseRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &releaseStore{}
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			t.Error("idle request to GitHub")
			return nil, context.Canceled
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go c.RunLocalRetries(ctx)
		time.Sleep(time.Minute)
		synctest.Wait()
		if store.reads.Load() != 0 {
			t.Error("idle follower read the store")
		}
		go c.RunRevocations(ctx)
		synctest.Wait()
		if store.reads.Load() != 1 {
			t.Error("missing read on election")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if store.reads.Load() != 5 {
			t.Errorf("got %d reads, want one on election and four per minute", store.reads.Load())
		}
	})
}

func TestDrainDuringJointOutage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &releaseStore{unavailable: true, readError: true}
		calls := 0
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		c.SetReleaseStore(store)
		start := time.Now()
		c.DiscardToken(t.Context(), sampleToken)
		c.Drain(t.Context())
		if len(store.entries) != 0 || calls != 2 || time.Since(start) != 4*time.Second {
			t.Fatal("expected two bounded attempts and no successful handoff")
		}
	})
}

func TestPendingAcrossRestarts(t *testing.T) {
	t.Parallel()
	store := &releaseStore{}
	status := http.StatusServiceUnavailable
	calls := 0
	client := func() *github.Client {
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodDelete || r.Header.Get("Authorization") != "Bearer "+sampleToken {
				t.Error("unexpected request")
			}
			calls++
			w := httptest.NewRecorder()
			w.WriteHeader(status)
			return w.Result(), nil
		})})
		c.SetReleaseStore(store)
		return c
	}
	ctx := t.Context()
	old := client()
	old.DiscardToken(ctx, sampleToken)
	if len(store.entries) != 1 || calls != 1 {
		t.Fatal("failed removal not durable before shutdown")
	}
	old.Drain(ctx)
	if len(store.entries) != 1 || calls != 2 {
		t.Fatal("lost record while GitHub unavailable")
	}
	status = http.StatusNoContent
	store.unavailable = true
	client().RetryRevocations(ctx)
	if len(store.entries) != 1 || calls != 3 {
		t.Fatal("lost record on interrupted takeover")
	}
	status = http.StatusUnauthorized
	store.unavailable = false
	client().RetryRevocations(ctx)
	if len(store.entries) != 0 || calls != 4 {
		t.Fatal("next leader did not finish cleanup")
	}
}

func TestStoreFailureStopsMints(t *testing.T) {
	t.Parallel()
	store := &releaseStore{unavailable: true}
	mints := 0
	c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		if r.Method == http.MethodPost {
			mints++
			w.WriteHeader(http.StatusCreated)
			_, _ = w.WriteString(`{"token":"example"}`)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return w.Result(), nil
	})})
	c.SetReleaseStore(store)
	c.DiscardToken(t.Context(), sampleToken)
	if _, err := c.InstallationRepositories(t.Context(), 42); err == nil || mints != 0 {
		t.Fatal("issued another token with storage blocked")
	}
	store.unavailable = false
	c.RetryRevocations(t.Context())
	if len(store.entries) != 1 {
		t.Fatal("did not retry recording the live credential")
	}
	_, _ = c.InstallationRepositories(t.Context(), 42)
	if mints != 1 {
		t.Fatal("did not resume issuance")
	}
}

func TestDrainRetriesDiscard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &releaseStore{}
		calls := 0
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			if calls == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
			return w.Result(), nil
		})})
		c.SetReleaseStore(store)
		c.DiscardToken(t.Context(), sampleToken)
		c.Drain(t.Context())
		if len(store.entries) != 0 || calls != 2 {
			t.Fatal("final attempt did not clear the record")
		}
	})
}

func TestDrainBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &releaseStore{}
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for _, token := range []string{"one", "two", "three"} {
			c.DiscardToken(ctx, token)
		}
		start := time.Now()
		c.Drain(t.Context())
		if len(store.entries) != 3 || time.Since(start) > 2*time.Second {
			t.Fatal("unconfirmed releases must survive the shared retry deadline")
		}
		time.Sleep(time.Hour)
		next := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			t.Error("retried expired credential")
			return nil, context.Canceled
		})})
		next.SetReleaseStore(store)
		next.RetryRevocations(t.Context())
		if len(store.entries) != 0 {
			t.Error("retained expired entries")
		}
	})
}
