// Package forgeapi implements the shared Gitea and Forgejo v1 wire protocol.
package forgeapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Protocol pairs a Renovate platform with its native delivery headers.
type Protocol struct {
	Name      string
	Signature string
	Event     string
	EventType string
}

var pathPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`)

// Names accepts one owner and one repository, with no traversal segments.
func (Protocol) Names() vcs.Names {
	return vcs.Names{Canonical: strings.ToLower, Valid: func(name string) bool {
		owner, repo, _ := strings.Cut(name, "/")
		return pathPattern.MatchString(name) && owner != "." && owner != ".." && repo != "." && repo != ".."
	}}
}

// Platform passes the instance root rather than the REST API URL to Renovate.
func (p Protocol) Platform(endpoint string) vcs.Platform {
	return vcs.Platform{Name: p.Name, Endpoint: strings.TrimRight(endpoint, "/") + "/", Deadline: time.Hour}
}

// Observer records forge HTTP attempts by provider and outcome.
type Observer interface {
	ObserveVCSRequest(provider, outcome string)
}

// Client uses one dedicated account for discovery, actor checks and runs.
type Client struct {
	metrics     Observer
	protocol    Protocol
	root, token string
	secret      []byte
	filter      *filter.Filter
	http        *http.Client
	botID       int64
}

// New prepares an API client that will not follow redirects.
func (p Protocol) New(endpoint, token, secret string, f *filter.Filter, client *http.Client) *Client {
	return p.NewWithMetrics(endpoint, token, secret, f, client, nil)
}

// NewWithMetrics adds an optional observer for API attempts.
func (p Protocol) NewWithMetrics(endpoint, token, secret string, f *filter.Filter, client *http.Client, m Observer) *Client {
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{metrics: m, protocol: p, root: strings.TrimRight(endpoint, "/"), token: token, secret: []byte(secret), filter: f, http: &transport}
}

// Identify records the authenticated bot ID before serving traffic.
func (c *Client) Identify(ctx context.Context) (int64, error) {
	var user struct {
		ID int64 `json:"id"`
	}
	if _, err := c.get(ctx, "/user", &user); err != nil {
		return 0, fmt.Errorf("identify bot: %w", err)
	}
	c.botID = user.ID
	return user.ID, nil
}

func (c *Client) get(ctx context.Context, path string, out any) (http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.root+"/api/v1"+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "token "+c.token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if c.metrics != nil {
		limited := resp != nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden && (resp.Header.Get("Retry-After") != "" || resp.Header.Get("X-RateLimit-Remaining") == "0"))
		c.metrics.ObserveVCSRequest(c.protocol.Name, vcs.RequestOutcome(resp, limited))
	}
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound && strings.HasPrefix(path, "/repos/") {
		return nil, vcs.ErrNotAccessible
	}
	if path == "/user" && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		return nil, fmt.Errorf("%s.token refused (HTTP %d); check the token and read:user permission", c.protocol.Name, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("forge API: status %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(out); err != nil {
		return nil, fmt.Errorf("decode forge response: %w", err)
	}
	return resp.Header, nil
}

type repository struct {
	ID           int64  `json:"id"`
	FullName     string `json:"full_name"`
	CloneURL     string `json:"clone_url"`
	Archived     bool   `json:"archived"`
	Empty        bool   `json:"empty"`
	Mirror       bool   `json:"mirror"`
	Fork         *bool  `json:"fork"`
	PullRequests bool   `json:"has_pull_requests"`
	Permissions  struct {
		Pull bool `json:"pull"`
		Push bool `json:"push"`
	} `json:"permissions"`
}

func (c *Client) metadata(r repository) (vcs.Repository, error) {
	if r.ID <= 0 || !c.protocol.Names().Valid(r.FullName) || r.Fork == nil {
		return vcs.Repository{}, errors.New("incomplete repository metadata")
	}
	if r.CloneURL != c.root+"/"+r.FullName+".git" {
		return vcs.Repository{}, errors.New("unexpected repository clone URL")
	}
	return vcs.Repository{FullName: r.FullName, Fork: *r.Fork, Archived: r.Archived, Disabled: r.Empty || r.Mirror || !r.PullRequests || !r.Permissions.Pull || !r.Permissions.Push}, nil
}

// Repositories walks numbered pages on the configured origin, even when the
// server clamps the requested limit. No Link URL receives the worker token.
func (c *Client) Repositories(ctx context.Context) ([]vcs.Repository, error) {
	var repos []vcs.Repository
	seen := make(map[int64]bool)
	var failures []error
	for page := 1; ; page++ {
		var batch []repository
		headers, err := c.get(ctx, "/user/repos?limit=50&page="+strconv.Itoa(page), &batch)
		if err != nil {
			return repos, errors.Join(err, errors.Join(failures...))
		}
		total, err := strconv.Atoi(headers.Get("X-Total-Count"))
		if len(batch) == 0 {
			if total > len(seen) {
				failures = append(failures, errors.New("incomplete repository inventory"))
			}
			break
		}
		previous := len(seen)
		for _, repo := range batch {
			if seen[repo.ID] {
				continue
			}
			seen[repo.ID] = true
			entry, err := c.metadata(repo)
			if err != nil {
				failures = append(failures, fmt.Errorf("repository %d: %w", repo.ID, err))
				continue
			}
			repos = append(repos, entry)
		}
		if len(seen) == previous {
			return repos, errors.New("repeated repository page")
		}
		if err == nil && len(seen) >= total {
			break
		}
	}
	return repos, errors.Join(failures...)
}

func (c *Client) authorize(ctx context.Context, name string, id int64) error {
	if !c.filter.Allows(name) {
		return vcs.ErrNotAccessible
	}
	owner, repo, _ := strings.Cut(name, "/")
	var current repository
	if _, err := c.get(ctx, "/repos/"+url.PathEscape(owner)+"/"+url.PathEscape(repo), &current); err != nil {
		return err
	}
	entry, err := c.metadata(current)
	if err != nil {
		return err
	}
	if !strings.EqualFold(entry.FullName, name) || (id != 0 && current.ID != id) || !c.filter.Match(entry) {
		return vcs.ErrNotAccessible
	}
	return nil
}

// Acquire checks current permissions even for manual and recovered work.
func (c *Client) Acquire(ctx context.Context, name string) (vcs.Credential, error) {
	if err := c.authorize(ctx, name, 0); err != nil {
		return vcs.Credential{}, err
	}
	return vcs.Credential{Value: c.token}, nil
}

// Release never revokes the account token shared by concurrent runs.
func (*Client) Release(context.Context, vcs.Credential) error { return nil }

// Discard leaves the shared account token valid.
func (*Client) Discard(context.Context, vcs.Credential) {}
