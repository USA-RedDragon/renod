package github

import (
	"context"
	"errors"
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
