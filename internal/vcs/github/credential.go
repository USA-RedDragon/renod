package github

import (
	"context"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const tokenLifetime = time.Hour

// Platform gives Renovate the configured API endpoint without normalizing it.
func Platform(endpoint string) vcs.Platform {
	return vcs.Platform{Name: "github", Endpoint: endpoint, Deadline: tokenLifetime}
}

// Acquire issues a repository-scoped credential for one run.
func (c *Client) Acquire(ctx context.Context, repository string) (vcs.Credential, error) {
	token, err := c.RepositoryToken(ctx, repository)
	if err != nil {
		return vcs.Credential{}, err
	}
	return vcs.Credential{Value: token, ExpiresBy: time.Now().Add(tokenLifetime).UTC().Format(time.RFC3339Nano)}, nil
}

// Release invalidates a stored credential unless it has already expired.
func (c *Client) Release(ctx context.Context, credential vcs.Credential) error {
	return c.release(ctx, credential, false)
}

func (c *Client) release(ctx context.Context, credential vcs.Credential, transient bool) error {
	ctx, cancel := context.WithTimeout(ctx, revokeTimeout)
	defer cancel()
	if credential.Value == "" || expiredCredential(credential) {
		return nil
	}
	return c.revoke(ctx, credential.Value, transient)
}

func expiredCredential(credential vcs.Credential) bool {
	expires, err := time.Parse(time.RFC3339Nano, credential.ExpiresBy)
	return err == nil && !expires.IsZero() && !time.Now().Before(expires)
}

// Discard takes responsibility for a credential no longer held by the runner.
func (c *Client) Discard(ctx context.Context, credential vcs.Credential) {
	if credential.Value != "" {
		c.discard(ctx, credential)
	}
}

// Names selects the owner/repository convention for GitHub Apps.
func Names() vcs.Names { return vcs.OwnerNames() }
