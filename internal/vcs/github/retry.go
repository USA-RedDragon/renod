package github

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	retryWorkers = 8
	retryBatch   = 3 * retryWorkers
)

type retryMode uint8

const (
	retryRegular retryMode = iota
	retryOneShot
	retryDrain
)

// RetryRevocations retries outstanding releases. Without a store, a one-shot
// retry uses the same shared HTTP deadline as shutdown.
func (c *Client) RetryRevocations(ctx context.Context) {
	mode := retryRegular
	if c.store == nil {
		mode = retryOneShot
	}
	c.retryRevocations(ctx, mode)
}

func (c *Client) retryRevocations(ctx context.Context, mode retryMode) {
	if !enterGate(ctx, c.retryGate) {
		return
	}
	defer func() { <-c.retryGate }()
	if mode != retryDrain {
		pass, cancel := context.WithCancel(ctx)
		defer cancel()
		if !c.startRetry(cancel) {
			return
		}
		defer c.finishRetry()
		ctx = pass
	}
	entries := c.retryEntries(ctx, mode == retryDrain)
	workers := retryWorkers
	if mode == retryOneShot {
		workers = 1
	}
	httpCtx := ctx
	if mode != retryRegular {
		var cancel context.CancelFunc
		httpCtx, cancel = context.WithTimeout(ctx, revokeTimeout)
		defer cancel()
	}
	remove, progress := c.attemptRevocations(httpCtx, entries, workers)
	if mode != retryDrain && progress != 0 {
		c.retryAfter = entries[progress-1]
	}
	c.persistPending(ctx, remove)
}

func (c *Client) startRetry(cancel context.CancelFunc) bool {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if c.draining {
		return false
	}
	c.retryCancel = cancel
	return true
}

func (c *Client) finishRetry() {
	c.revokeMu.Lock()
	c.retryCancel = nil
	c.revokeMu.Unlock()
}

func compareCredential(a, b vcs.Credential) int {
	if byValue := cmp.Compare(a.Value, b.Value); byValue != 0 {
		return byValue
	}
	return cmp.Compare(a.ExpiresBy, b.ExpiresBy)
}

func (c *Client) retryEntries(ctx context.Context, draining bool) []vcs.Credential {
	if draining {
		return c.drainEntries()
	}
	entries := c.mergePending(c.sharedPending(ctx))
	if len(entries) == 0 {
		return entries
	}
	slices.SortFunc(entries, compareCredential)
	entries = slices.Compact(entries)
	start, found := slices.BinarySearchFunc(entries, c.retryAfter, compareCredential)
	if found {
		start++
	}
	batch := make([]vcs.Credential, min(len(entries), retryBatch))
	for i := range batch {
		batch[i] = entries[(start+i)%len(entries)]
	}
	return batch
}

func (c *Client) drainEntries() []vcs.Credential {
	c.revokeMu.Lock()
	entries := make([]vcs.Credential, len(c.pending))
	front, back := 0, len(entries)
	for credential, state := range c.pending {
		if state.deferred {
			entries[front] = credential
			front++
		} else {
			back--
			entries[back] = credential
		}
	}
	c.revokeMu.Unlock()
	slices.SortFunc(entries[:front], compareCredential)
	slices.SortFunc(entries[front:], compareCredential)
	return entries
}

func (c *Client) mergePending(shared []vcs.Credential) []vcs.Credential {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	entries := make([]vcs.Credential, 0, len(shared)+len(c.pending))
	for cred := range c.pending {
		entries = append(entries, cred)
	}
	for _, cred := range shared {
		if _, local := c.pending[cred]; !local {
			entries = append(entries, cred)
		}
	}
	return entries
}

type retryResult struct {
	attempted, considered, released bool
}

func (c *Client) attemptRevocations(ctx context.Context, entries []vcs.Credential, workers int) ([]vcs.Credential, int) {
	var group sync.WaitGroup
	var next atomic.Int64
	deadline, bounded := ctx.Deadline()
	results := make([]retryResult, len(entries))
	for range min(workers, len(entries)) {
		group.Go(func() {
			for ctx.Err() == nil && (!bounded || time.Now().Before(deadline)) {
				i := int(next.Add(1) - 1)
				if i >= len(entries) {
					return
				}
				err := c.release(ctx, entries[i], true)
				var pause *revocationPauseError
				paused := errors.As(err, &pause)
				results[i] = retryResult{attempted: !paused, considered: !paused || !pause.shared, released: err == nil}
			}
		})
	}
	group.Wait()
	var remove []vcs.Credential
	progress := 0
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	for i, result := range results {
		if result.released {
			remove = append(remove, entries[i])
		}
		if result.considered && progress == i {
			progress++
		}
		if state, local := c.pending[entries[i]]; result.attempted && ctx.Err() == nil && local && state.deferred {
			state.deferred = false
			c.pending[entries[i]] = state
		}
	}
	return remove, progress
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
				c.retryRevocations(ctx, retryRegular)
			}
		}
	}
}

// RunRevocations recovers pending releases on election and while leading.
func (c *Client) RunRevocations(ctx context.Context) {
	if c.metrics != nil {
		c.beginRevocationMetrics(ctx.Done())
		defer c.endRevocationMetrics()
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		c.retryRevocations(ctx, retryRegular)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
