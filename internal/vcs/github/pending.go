package github

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const storeTimeout = 2 * time.Second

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
	if err := c.Release(ctx, credential); err == nil {
		return
	}
	c.revokeMu.Lock()
	c.discarded = true
	c.pending[credential] = true
	if c.store != nil && c.batch == nil {
		c.batch = make(chan struct{})
		if !c.writing {
			c.writing = true
			c.mintWorkers.Go(c.flush)
		}
	}
	done := c.batch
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
		add := slices.Collect(maps.Keys(c.pending))
		c.revokeMu.Unlock()
		ok := c.update(context.Background(), add, nil)
		c.revokeMu.Lock()
		if ok {
			for _, cred := range add {
				delete(c.pending, cred)
			}
		}
		c.blocked = len(c.pending) > 0 && !ok
		close(done)
	}
	c.writing = false
	c.revokeMu.Unlock()
}

func (c *Client) update(ctx context.Context, add, remove []vcs.Credential) bool {
	if c.store == nil || len(add)+len(remove) == 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	if err := c.store.UpdateReleases(ctx, add, remove); err != nil {
		slog.ErrorContext(ctx, "Could not persist pending token releases", "add", len(add), "remove", len(remove))
		return false
	}
	return true
}

// RetryRevocations retries outstanding releases with one shared HTTP budget.
func (c *Client) RetryRevocations(ctx context.Context) {
	c.revokeMu.Lock()
	pending := maps.Clone(c.pending)
	c.revokeMu.Unlock()
	if c.store != nil {
		read, cancel := context.WithTimeout(ctx, storeTimeout)
		entries, err := c.store.PendingReleases(read)
		cancel()
		if err != nil {
			slog.ErrorContext(ctx, "Could not read pending token releases")
		}
		for _, cred := range entries {
			pending[cred] = false
		}
	}
	retry, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	var add, remove []vcs.Credential
	for cred, local := range pending {
		if c.release(retry, cred) == nil {
			remove = append(remove, cred)
		} else if local {
			add = append(add, cred)
		}
	}
	saved := c.update(ctx, add, remove)
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	for _, cred := range remove {
		delete(c.pending, cred)
	}
	if saved {
		for _, cred := range add {
			delete(c.pending, cred)
		}
	}
	if len(c.pending) == 0 {
		c.blocked = false
	}
}

// RunLocalRetries retries a failed store write even on a follower.
func (c *Client) RunLocalRetries(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.revokeMu.Lock()
			blocked := c.blocked
			c.revokeMu.Unlock()
			if blocked {
				c.RetryRevocations(ctx)
			}
		}
	}
}

// RunRevocations recovers pending releases on election and while leading.
func (c *Client) RunRevocations(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		c.RetryRevocations(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
