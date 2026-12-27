package github

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"time"
)

const revokeTimeout = 2 * time.Second

// RevokeToken invalidates an installation token. An expired or revoked token is already unusable.
func (c *Client) RevokeToken(ctx context.Context, token string) error {
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	return c.revoke(ctx, token)
}

func (c *Client) revoke(ctx context.Context, token string) error {
	const path = "/installation/token"
	req, err := newRequest(ctx, http.MethodDelete, c.endpoint+path, token, nil)
	if err != nil {
		return errors.New("invalid GitHub revocation request")
	}
	resp, err := c.installationHTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("GitHub revocation request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusUnauthorized {
		return nil
	}
	return &StatusError{Method: http.MethodDelete, Path: path, Status: resp.StatusCode}
}

// DiscardToken revokes a transient token, retaining failures in memory for retry.
func (c *Client) DiscardToken(ctx context.Context, token string) {
	expires := time.Now().Add(tokenLifetime)
	if err := c.RevokeToken(ctx, token); err != nil {
		slog.WarnContext(ctx, "Could not revoke GitHub installation token; will retry", "error", err)
		c.revokeMu.Lock()
		if _, exists := c.pending[token]; !exists {
			c.pending[token] = expires
		}
		c.revokeMu.Unlock()
	}
}

// RetryRevocations retries transient token cleanup within a single request budget.
func (c *Client) RetryRevocations(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	c.revokeMu.Lock()
	pending := maps.Clone(c.pending)
	c.revokeMu.Unlock()
	for token, expires := range pending {
		if time.Now().Before(expires) {
			if ctx.Err() != nil || c.revoke(ctx, token) != nil {
				continue
			}
		}
		c.revokeMu.Lock()
		delete(c.pending, token)
		c.revokeMu.Unlock()
	}
}

// RunRevocations retries discarded tokens until shutdown.
func (c *Client) RunRevocations(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.RetryRevocations(ctx)
		}
	}
}
