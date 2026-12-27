package github

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const storeTimeout = 2 * time.Second

// Persisted local discards stay tracked so shutdown can attempt those whose
// original DELETE was suppressed by cancellation or cooldown.
type pendingRelease struct {
	unsaved, deferred bool
}

// SetReleaseStore configures the shared credential store before the first request.
func (c *Client) SetReleaseStore(store vcs.ReleaseStore) { c.store = store }

// DiscardToken releases an unused installation token and records failures immediately.
func (c *Client) DiscardToken(ctx context.Context, token string) {
	if token != "" {
		c.discard(ctx, vcs.Credential{Value: token})
	}
}

func (c *Client) discard(ctx context.Context, credential vcs.Credential) {
	if _, err := time.Parse(time.RFC3339Nano, credential.ExpiresBy); err != nil {
		credential.ExpiresBy = time.Now().Add(tokenLifetime).UTC().Format(time.RFC3339Nano)
	}
	err := c.release(ctx, credential, true)
	if err == nil {
		return
	}
	deferred := ctx.Err() != nil || isRevocationPaused(err)
	c.revokeMu.Lock()
	if previous, ok := c.pending[credential]; ok {
		previous.deferred = previous.deferred && deferred
		c.pending[credential] = previous
	} else {
		c.pending[credential] = pendingRelease{unsaved: true, deferred: deferred}
		c.publishPendingRevocations()
	}
	var done chan struct{}
	if c.store != nil && !c.draining {
		if c.batch == nil {
			c.batch = make(chan struct{})
		}
		done = c.batch
		if !c.writing {
			c.writing = true
			c.mintWorkers.Go(c.flush)
		}
	}
	c.revokeMu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
	slog.WarnContext(ctx, "Could not revoke GitHub installation token; will retry")
}

// A canceled leader need not wait for storage. One writer batches concurrent
// failures, including arrivals while the previous write was in flight.
func (c *Client) flush() {
	c.revokeMu.Lock()
	for c.batch != nil {
		done := c.batch
		c.batch = nil
		if !c.draining {
			c.revokeMu.Unlock()
			c.persistPending(context.Background(), nil)
			c.revokeMu.Lock()
		}
		close(done)
	}
	c.writing = false
	c.revokeMu.Unlock()
}

func enterGate(ctx context.Context, gate chan<- struct{}) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case gate <- struct{}{}:
		return true
	}
}

func (c *Client) sharedPending(ctx context.Context) []vcs.Credential {
	if c.store == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if !enterGate(ctx, c.storeGate) {
		return nil
	}
	defer func() { <-c.storeGate }()
	entries, err := c.store.PendingReleases(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "Could not read pending token releases")
		return nil
	}
	c.observeSharedPending(entries)
	return entries
}

func (c *Client) persistPending(ctx context.Context, remove []vcs.Credential) {
	if c.store == nil {
		c.recordPending(nil, remove, true)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if !enterGate(ctx, c.storeGate) {
		c.recordPending(nil, nil, false)
		return
	}
	defer func() { <-c.storeGate }()
	add := c.unsavedPending(remove)
	if len(add)+len(remove) == 0 {
		c.recordPending(nil, nil, true)
		return
	}
	if err := c.store.UpdateReleases(ctx, add, remove); err != nil {
		slog.ErrorContext(ctx, "Could not persist pending token releases", "add", len(add), "remove", len(remove))
		c.recordPending(nil, nil, false)
		return
	}
	c.recordPending(add, remove, true)
}

func (c *Client) unsavedPending(remove []vcs.Credential) []vcs.Credential {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	var add []vcs.Credential
	for cred, state := range c.pending {
		if expiredCredential(cred) {
			delete(c.pending, cred)
		} else if state.unsaved && !slices.Contains(remove, cred) {
			add = append(add, cred)
		}
	}
	return add
}

func (c *Client) recordPending(add, remove []vcs.Credential, saved bool) {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	for _, cred := range remove {
		delete(c.pending, cred)
		delete(c.sharedPendingMetrics, cred)
	}
	for _, cred := range add {
		state := c.pending[cred]
		state.unsaved = false
		c.pending[cred] = state
		if c.sharedPendingMetrics != nil {
			c.sharedPendingMetrics[cred] = struct{}{}
		}
	}
	c.publishPendingRevocations()
	for _, state := range c.pending {
		if state.unsaved {
			c.blocked = c.blocked || !saved
			return
		}
	}
	c.blocked = false
}
