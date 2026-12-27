package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const pageSize = 100

// Repositories lists the repositories of every installation that is not
// suspended. It may return repositories from successful pages together with an error.
func (c *Client) Repositories(ctx context.Context) ([]vcs.Repository, error) {
	ids, listErr := c.installationIDs(ctx)
	if isRateLimited(listErr) {
		return nil, listErr
	}
	var repos []vcs.Repository
	errs := []error{listErr}
	for _, id := range ids {
		found, err := c.InstallationRepositories(ctx, id)
		for _, repo := range found {
			repos = append(repos, repo.metadata())
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("installation %d: %w", id, err))
			if isRateLimited(err) {
				break
			}
		}
	}
	return repos, errors.Join(errs...)
}

func (c *Client) installationIDs(ctx context.Context) ([]int64, error) {
	var ids []int64
	seen := make(map[string]struct{})
	for target := c.endpoint + fmt.Sprintf("/app/installations?per_page=%d&page=1", pageSize); target != ""; {
		jwt, err := c.jwt()
		if err != nil {
			return ids, err
		}
		var batch []struct {
			ID          int64      `json:"id"`
			SuspendedAt *time.Time `json:"suspended_at"`
		}
		resp, err := do(ctx, c.http, http.MethodGet, target, jwt, nil, &batch)
		if err != nil {
			return ids, err
		}
		for _, installation := range batch {
			if installation.SuspendedAt == nil {
				ids = append(ids, installation.ID)
			}
		}
		target, err = nextPage(resp, seen)
		if err != nil {
			return ids, err
		}
	}
	return ids, nil
}

// InstallationRepositories lists the repositories accessible to one installation.
// It may return repositories from successful pages together with an error.
func (c *Client) InstallationRepositories(ctx context.Context, id int64) ([]Repository, error) {
	if !c.begin() {
		return nil, context.Canceled
	}
	defer c.mintWorkers.Done()
	jwt, err := c.jwt()
	if err != nil {
		return nil, err
	}
	token, err := c.installationToken(ctx, jwt, id, tokenRequest{Permissions: map[string]string{"metadata": "read"}})
	if err != nil {
		return nil, err
	}
	defer c.DiscardToken(ctx, token)
	var repos []Repository
	seen := make(map[string]struct{})
	for target := c.endpoint + fmt.Sprintf("/installation/repositories?per_page=%d&page=1", pageSize); target != ""; {
		var batch struct {
			Repositories []Repository `json:"repositories"`
		}
		resp, err := do(ctx, c.installationHTTP, http.MethodGet, target, token, nil, &batch)
		if err != nil {
			return repos, repositoryListError(ctx, err, token)
		}
		repos = append(repos, batch.Repositories...)
		target, err = nextPage(resp, seen)
		if err != nil {
			return repos, errors.New("invalid repository pagination link")
		}
	}
	return repos, nil
}

func repositoryListError(ctx context.Context, err error, token string) error {
	var status *StatusError
	if errors.As(err, &status) {
		status.Body = ""
		status.RetryAfter = ""
		if strings.Contains(status.Path, token) {
			status.Path = "/installation/repositories"
		}
		return status
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return errors.New("could not fetch installation repositories")
}

func nextPage(resp *http.Response, seen map[string]struct{}) (string, error) {
	for _, link := range resp.Header.Values("Link") {
		before, _, ok := strings.Cut(link, `>; rel="next"`)
		if !ok {
			continue
		}
		current := resp.Request.URL
		next, err := current.Parse(before[strings.LastIndexByte(before, '<')+1:])
		if err != nil {
			return "", fmt.Errorf("parse next page: %w", err)
		}
		if next.User != nil || !sameOrigin(current, next) {
			return "", errors.New("next page points to a different API origin")
		}
		next.Fragment = ""
		seen[current.String()] = struct{}{}
		target := next.String()
		if _, ok := seen[target]; ok {
			return "", errors.New("GitHub pagination repeats a page")
		}
		return target, nil
	}
	return "", nil
}
