package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const pageSize = 100

// Repositories lists the repositories of every installation that is not
// suspended. When some installations fail, it returns the repositories of the
// others together with the error.
func (c *Client) Repositories(ctx context.Context) ([]Repository, error) {
	jwt, err := c.jwt()
	if err != nil {
		return nil, err
	}
	var ids []int64
	for page := 1; ; page++ {
		var batch []struct {
			ID          int64      `json:"id"`
			SuspendedAt *time.Time `json:"suspended_at"`
		}
		path := fmt.Sprintf("/app/installations?per_page=%d&page=%d", pageSize, page)
		if err := c.do(ctx, http.MethodGet, path, jwt, nil, &batch); err != nil {
			return nil, err
		}
		for _, installation := range batch {
			if installation.SuspendedAt == nil {
				ids = append(ids, installation.ID)
			}
		}
		if len(batch) < pageSize {
			break
		}
	}
	var repos []Repository
	var errs []error
	for _, id := range ids {
		found, err := c.InstallationRepositories(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Errorf("installation %d: %w", id, err))
			continue
		}
		repos = append(repos, found...)
	}
	return repos, errors.Join(errs...)
}

// InstallationRepositories lists the repositories accessible to one installation.
func (c *Client) InstallationRepositories(ctx context.Context, id int64) ([]Repository, error) {
	jwt, err := c.jwt()
	if err != nil {
		return nil, err
	}
	token, err := c.installationToken(ctx, jwt, id, tokenRequest{Permissions: map[string]string{"metadata": "read"}})
	if err != nil {
		return nil, err
	}
	var repos []Repository
	for page := 1; ; page++ {
		var batch struct {
			Repositories []Repository `json:"repositories"`
		}
		path := fmt.Sprintf("/installation/repositories?per_page=%d&page=%d", pageSize, page)
		if err := c.do(ctx, http.MethodGet, path, token, nil, &batch); err != nil {
			return nil, err
		}
		repos = append(repos, batch.Repositories...)
		if len(batch.Repositories) < pageSize {
			return repos, nil
		}
	}
}
