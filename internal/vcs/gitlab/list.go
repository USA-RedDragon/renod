package gitlab

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	keysetCursor     = "id_after"
	maxPages         = 1000
	listingTimeout   = 5 * time.Minute
	errBadPagination = vcs.UpstreamError("invalid GitLab project pagination")
)

// Repositories lists projects with at least Developer access, including subgroup projects.
func (c *Client) Repositories(ctx context.Context) ([]vcs.Repository, error) {
	ctx, cancel := context.WithTimeout(ctx, listingTimeout)
	defer cancel()
	query := url.Values{
		"membership": {"true"}, "min_access_level": {strconv.Itoa(developer)},
		"pagination": {"keyset"}, "per_page": {"100"}, "order_by": {"id"}, "sort": {"asc"},
	}
	seen := make(map[string]struct{})
	var repos []vcs.Repository
	var cursor int64
	var resultErr error
	for range maxPages {
		var projects []project
		headers, err := c.get(ctx, projectsResource+"?"+query.Encode(), &projects)
		if err != nil {
			return repos, errors.Join(resultErr, err)
		}
		if err := c.resolvePageForks(ctx, projects); err != nil {
			return repos, errors.Join(resultErr, err)
		}
		for i := range projects {
			p := &projects[i]
			if !p.valid() {
				resultErr = errInvalidResponse
				continue
			}
			key := strings.ToLower(p.FullName)
			if _, exists := seen[key]; !exists {
				repos = append(repos, p.metadata())
				seen[key] = struct{}{}
			}
		}
		next, err := c.nextCursor(headers, query, cursor)
		if err != nil || next == 0 {
			return repos, errors.Join(resultErr, err)
		}
		cursor = next
		query.Set(keysetCursor, strconv.FormatInt(cursor, 10))
	}
	return repos, errors.Join(resultErr, vcs.UpstreamError("GitLab project page limit exceeded"))
}

func (c *Client) nextCursor(headers http.Header, query url.Values, previous int64) (int64, error) {
	next, err := nextLink(headers.Values("Link"))
	if err != nil {
		return 0, err
	}
	if next == "" {
		if headers.Get("X-Next-Page") != "" {
			return 0, errBadPagination
		}
		return 0, nil
	}
	base, err := url.Parse(c.endpoint + projectsResource)
	if err != nil {
		return 0, errBadPagination
	}
	link, err := base.Parse(next)
	if err != nil || link.Scheme != base.Scheme || !strings.EqualFold(link.Host, base.Host) || link.User != nil ||
		link.EscapedPath() != base.EscapedPath() || strings.Contains(next, "#") {
		return 0, errBadPagination
	}
	params, err := url.ParseQuery(link.RawQuery)
	if err != nil {
		return 0, errBadPagination
	}
	for key, values := range params {
		if len(values) != 1 || !validLinkParam(query, key, values[0]) {
			return 0, errBadPagination
		}
	}
	cursor, err := strconv.ParseInt(params.Get(keysetCursor), 10, 64)
	if err != nil || cursor <= previous {
		return 0, errBadPagination
	}
	return cursor, nil
}

func validLinkParam(query url.Values, key, value string) bool {
	if key == keysetCursor {
		return true
	}
	if query.Has(key) {
		return query.Get(key) == value
	}
	// GitLab includes resolved API defaults even in keyset links. These are
	// validated but not copied; only id_after is taken into the next request.
	switch key {
	case "page":
		return value == "1"
	case "imported", "owned", "simple", "starred", "statistics", "with_custom_attributes", "with_issues_enabled", "with_merge_requests_enabled":
		return value == "false"
	default:
		return false
	}
}

func nextLink(headers []string) (string, error) {
	var next string
	for _, header := range headers {
		for entry := range strings.SplitSeq(header, ",") {
			entry = strings.TrimSpace(entry)
			uri, params, ok := strings.Cut(entry, ">")
			if !ok || !strings.HasPrefix(uri, "<") {
				return "", errBadPagination
			}
			for param := range strings.SplitSeq(params, ";") {
				key, value, _ := strings.Cut(strings.TrimSpace(param), "=")
				if key != "rel" || strings.Trim(value, `"`) != "next" {
					continue
				}
				if next != "" || len(uri) < 2 {
					return "", errBadPagination
				}
				next = uri[1:]
			}
		}
	}
	return next, nil
}
