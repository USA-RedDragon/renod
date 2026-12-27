package github_test

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

type delayedReleaseStore struct {
	releaseStore
	readLatency time.Duration
	writeWait   chan struct{}
}

func (s *delayedReleaseStore) PendingReleases(ctx context.Context) ([]vcs.Credential, error) {
	if s.readLatency != 0 {
		select {
		case <-time.After(s.readLatency):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.releaseStore.PendingReleases(ctx)
}

func (s *delayedReleaseStore) UpdateReleases(ctx context.Context, add, remove []vcs.Credential) error {
	if s.writeWait != nil {
		select {
		case <-s.writeWait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.releaseStore.UpdateReleases(ctx, add, remove)
}

func TestRevocationPassBudgetsStoreAndHTTP(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		examples := pendingExamples(24)
		const readLatency = 2*time.Second - time.Millisecond
		store := &delayedReleaseStore{releaseStore: releaseStore{entries: examples[:23], unavailable: true}}
		var calls atomic.Int32
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c.Discard(ctx, examples[23])
		synctest.Wait()
		store.unavailable = false
		store.readLatency = readLatency
		store.writeWait = make(chan struct{})
		start := time.Now()
		c.RetryRevocations(t.Context())
		if calls.Load() != 24 || time.Since(start) != readLatency+8*time.Second {
			t.Errorf("retry made %d requests in %v; want 24 over read + 6s HTTP + 2s write", calls.Load(), time.Since(start))
		}
		store.writeWait = nil
		c.RetryRevocations(t.Context())
		if len(store.entries) != len(examples) {
			t.Error("the timed-out write lost the local credential")
		}
	})
}

func TestDrainBudgetsBlockedStoreWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &delayedReleaseStore{releaseStore: releaseStore{unavailable: true}}
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		c.SetReleaseStore(store)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c.DiscardToken(ctx, sampleToken)
		synctest.Wait()
		store.unavailable = false
		store.writeWait = make(chan struct{})
		start := time.Now()
		c.Drain(t.Context())
		if store.reads.Load() != 0 || len(store.entries) != 0 || time.Since(start) != 4*time.Second {
			t.Errorf("drain used %d shared reads, saved %d credentials and took %v; want just 2s HTTP + 2s write", store.reads.Load(), len(store.entries), time.Since(start))
		}
		store.writeWait = nil
		c.Drain(t.Context())
		if len(store.entries) != 1 {
			t.Error("failed final store write lost the local credential")
		}
	})
}
