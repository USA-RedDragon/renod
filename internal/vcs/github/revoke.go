package github

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	revocationPath = "/installation/token"
	revokeTimeout  = 2 * time.Second
)

// RevokeToken invalidates an installation token. An expired or revoked token is already unusable.
func (c *Client) RevokeToken(ctx context.Context, token string) error {
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	return c.revoke(ctx, token)
}

func (c *Client) revoke(ctx context.Context, token string) error {
	if err := c.revocationPaused(); err != nil {
		return err
	}
	req, err := newRequest(ctx, http.MethodDelete, c.endpoint+revocationPath, token, nil)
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
	status := &StatusError{Method: http.MethodDelete, Path: revocationPath, Status: resp.StatusCode, limited: revocationLimited(resp)}
	if status.limited {
		c.pauseRevocation(status.Status, revocationResume(resp.Header, time.Now()))
	}
	return status
}

func revocationLimited(resp *http.Response) bool {
	if resp.StatusCode == http.StatusTooManyRequests {
		return true
	}
	if resp.StatusCode != http.StatusForbidden {
		return false
	}
	if resp.Header.Get("Retry-After") != "" || resp.Header.Get("X-RateLimit-Remaining") == "0" {
		return true
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	return strings.Contains(strings.ToLower(string(body)), "secondary rate limit")
}

func revocationResume(header http.Header, now time.Time) time.Time {
	var resume time.Time
	after := header.Get("Retry-After")
	if seconds, err := strconv.ParseInt(after, 10, 64); err == nil && seconds > 0 && seconds <= math.MaxInt64/int64(time.Second) {
		resume = now.Add(time.Duration(seconds) * time.Second)
	} else if date, err := http.ParseTime(after); err == nil {
		resume = date
	}
	if header.Get("X-RateLimit-Remaining") == "0" {
		if reset, err := strconv.ParseInt(header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			if date := time.Unix(reset, 0); date.After(resume) {
				resume = date
			}
		}
	}
	if resume.After(now) {
		return resume
	}
	return now.Add(time.Minute)
}

func (c *Client) pauseRevocation(code int, until time.Time) {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if until.After(c.cooldownUntil) {
		c.cooldownUntil = until
		c.cooldownStatus = code
	}
}

type revocationPauseError struct{ *StatusError }

func (e *revocationPauseError) Unwrap() error { return e.StatusError }

func (c *Client) revocationPaused() error {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if !time.Now().Before(c.cooldownUntil) {
		return nil
	}
	return &revocationPauseError{&StatusError{Method: http.MethodDelete, Path: revocationPath, Status: c.cooldownStatus, limited: true}}
}

func isRevocationPaused(err error) bool {
	var paused *revocationPauseError
	return errors.As(err, &paused)
}
