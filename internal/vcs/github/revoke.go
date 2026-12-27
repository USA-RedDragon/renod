package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	revocationPath     = "/installation/token"
	revokeTimeout      = 2 * time.Second
	maxRevocationPause = 5 * time.Minute
)

// RevokeToken invalidates an installation token. An expired or revoked token is already unusable.
func (c *Client) RevokeToken(ctx context.Context, token string) error {
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	return c.revoke(ctx, token, false)
}

func (c *Client) revoke(ctx context.Context, token string, transient bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.revocationPaused(token); err != nil {
		return err
	}
	req, err := newRequest(ctx, http.MethodDelete, c.endpoint+revocationPath, token, nil)
	if err != nil {
		return errors.New("invalid GitHub revocation request")
	}
	resp, err := c.installationHTTP.Do(req)
	if err != nil {
		c.installationHTTP.observe(nil, false)
		c.recordRevocationFailure(transient)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("GitHub revocation request failed")
	}
	defer func() { _ = resp.Body.Close() }()
	limited := c.pauseRevocation(token, resp)
	c.installationHTTP.observe(resp, limited)
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusUnauthorized {
		return nil
	}
	c.recordRevocationFailure(transient)
	return &StatusError{Method: http.MethodDelete, Path: revocationPath, Status: resp.StatusCode, limited: limited}
}

func (c *Client) recordRevocationFailure(transient bool) {
	if transient && c.metrics != nil {
		c.metrics.RecordTransientCredentialReleaseFailure()
	}
}

func (c *Client) pauseRevocation(token string, resp *http.Response) bool {
	if resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusTooManyRequests {
		return false
	}
	primary := resp.Header.Get("X-RateLimit-Remaining") == "0"
	after := resp.Header.Get("Retry-After")
	// A Retry-After alone does not make a known primary limit global.
	secondary := !primary && after != ""
	if !secondary {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		secondary = strings.Contains(strings.ToLower(string(body)), "secondary rate limit")
	}
	if !primary && !secondary && resp.StatusCode != http.StatusTooManyRequests {
		return false
	}
	now := time.Now()
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if primary || !secondary {
		reset := time.Time{}
		if primary {
			if seconds, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64); err == nil && seconds > now.Unix() {
				reset = time.Unix(min(seconds, now.Add(maxRevocationPause).Unix()), 0)
			}
		}
		resume := retryAfter(after, now)
		if reset.After(resume) {
			resume = reset
		}
		c.pauseCredential(token, revocationCooldown{until: boundedPause(resume, now), status: resp.StatusCode}, now)
	}
	if secondary {
		until := boundedPause(retryAfter(after, now), now)
		if until.After(c.sharedCooldown.until) {
			c.sharedCooldown = revocationCooldown{until: until, status: resp.StatusCode}
		}
	}
	return true
}

func retryAfter(header string, now time.Time) time.Time {
	if seconds, err := strconv.ParseInt(header, 10, 64); err == nil && seconds > 0 {
		return now.Add(time.Duration(min(seconds, int64(maxRevocationPause/time.Second))) * time.Second)
	}
	date, _ := http.ParseTime(header)
	return date
}

func boundedPause(until, now time.Time) time.Time {
	if !until.After(now) {
		return now.Add(time.Minute)
	}
	return now.Add(min(until.Sub(now), maxRevocationPause))
}

type revocationCooldown struct {
	until  time.Time
	status int
}

func (c *Client) pauseCredential(token string, pause revocationCooldown, now time.Time) {
	if !now.Before(c.cooldownSweepAt) {
		for value, cooldown := range c.credentialCooldowns {
			if !now.Before(cooldown.until) {
				delete(c.credentialCooldowns, value)
			}
		}
		c.cooldownSweepAt = now.Add(maxRevocationPause)
	}
	if c.credentialCooldowns == nil {
		c.credentialCooldowns = make(map[string]revocationCooldown)
	}
	if pause.until.After(c.credentialCooldowns[token].until) {
		c.credentialCooldowns[token] = pause
	}
}

type revocationPauseError struct {
	*StatusError
	shared bool
}

func (e *revocationPauseError) Unwrap() error { return e.StatusError }

func (*revocationPauseError) Is(target error) bool { return target == vcs.ErrReleaseDeferred }

func (c *Client) revocationPaused(token string) error {
	now := time.Now()
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	shared := now.Before(c.sharedCooldown.until)
	code := c.sharedCooldown.status
	if !shared {
		pause, ok := c.credentialCooldowns[token]
		if !ok {
			return nil
		}
		if !now.Before(pause.until) {
			delete(c.credentialCooldowns, token)
			return nil
		}
		code = pause.status
	}
	return &revocationPauseError{StatusError: &StatusError{Method: http.MethodDelete, Path: revocationPath, Status: code, limited: true}, shared: shared}
}

func isRevocationPaused(err error) bool {
	var paused *revocationPauseError
	return errors.As(err, &paused)
}
