package gitlab

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	projectsResource = "projects"
	projectResource  = projectsResource + "/"
	developer        = 30
	disabled         = "disabled"
)

type access struct {
	Level int `json:"access_level"`
}

type permissions struct {
	Project access `json:"project_access"`
	Group   access `json:"group_access"`
}

type project struct {
	ID           int64        `json:"id"`
	FullName     string       `json:"path_with_namespace"`
	Default      string       `json:"default_branch"`
	Archived     *bool        `json:"archived"`
	Empty        bool         `json:"empty_repo"`
	Mirror       bool         `json:"mirror"`
	Repository   string       `json:"repository_access_level"`
	MergeRequest string       `json:"merge_requests_access_level"`
	Pending      string       `json:"marked_for_deletion_at"`
	PendingOn    string       `json:"marked_for_deletion_on"`
	ForkedFrom   *struct{}    `json:"forked_from_project"`
	Permissions  *permissions `json:"permissions"`
	hiddenFork   bool
}

// ValidRepository reports whether name is a safe GitLab project path, including subgroups.
func ValidRepository(name string) bool {
	if !strings.Contains(name, "/") || len(name) > 8192 {
		return false
	}
	for part := range strings.SplitSeq(name, "/") {
		if !validPathSegment(part) {
			return false
		}
	}
	return true
}

func validPathSegment(part string) bool {
	if part == "" || part == "." || part == ".." || part[0] == '-' || len(part) > 255 {
		return false
	}
	for i := range len(part) {
		c := part[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '-', c == '_':
		default:
			return false
		}
	}
	lower := strings.ToLower(part)
	return !strings.HasSuffix(lower, ".git") && !strings.HasSuffix(lower, ".atom")
}

func (p *project) valid() bool {
	return p.ID > 0 && p.Archived != nil && ValidRepository(p.FullName)
}

func (p *project) forked() bool { return p.ForkedFrom != nil || p.hiddenFork }

func (p *project) metadata() vcs.Repository {
	return vcs.Repository{
		FullName: p.FullName, Archived: *p.Archived, Fork: p.forked(),
		Disabled: p.Empty || p.Mirror || p.Default == "" || p.Repository == disabled || p.MergeRequest == disabled || p.Pending != "" || p.PendingOn != "",
	}
}

func (p *project) hasDeveloper() bool {
	return p.Permissions != nil && max(p.Permissions.Project.Level, p.Permissions.Group.Level) >= developer
}

func (c *Client) project(ctx context.Context, resource string) (project, error) {
	var p project
	if _, err := c.get(ctx, projectResource+resource, &p); err != nil {
		return project{}, projectAccessError(err)
	}
	if !p.valid() {
		return project{}, errInvalidResponse
	}
	return p, nil
}

func (c *Client) verifyAccess(ctx context.Context, p *project) error {
	metadata := p.metadata()
	if metadata.Archived || metadata.Disabled {
		return vcs.ErrNotAccessible
	}
	if p.hasDeveloper() {
		return nil
	}
	// The REST project permissions do not necessarily include invited-group membership.
	id, err := c.Principal(ctx)
	if err != nil {
		return err
	}
	var member struct {
		ID    int64  `json:"id"`
		Level int    `json:"access_level"`
		State string `json:"state"`
	}
	resource := projectResource + strconv.FormatInt(p.ID, 10) + "/members/all/" + strconv.FormatInt(id, 10)
	if _, err := c.get(ctx, resource, &member); err != nil {
		return projectAccessError(err)
	}
	if member.ID != id || member.State == "" {
		return errInvalidResponse
	}
	if member.State != "active" || member.Level < developer {
		return vcs.ErrNotAccessible
	}
	return nil
}

func projectAccessError(err error) error {
	var status statusError
	if errors.As(err, &status) && status.code == http.StatusNotFound {
		return vcs.ErrNotAccessible
	}
	return err
}

// Acquire validates current project access before handing out the configured token.
func (c *Client) Acquire(ctx context.Context, repository string) (vcs.Credential, error) {
	if !ValidRepository(repository) {
		return vcs.Credential{}, vcs.ErrNotAccessible
	}
	p, err := c.project(ctx, url.PathEscape(repository))
	if err != nil {
		return vcs.Credential{}, err
	}
	if !strings.EqualFold(p.FullName, repository) {
		return vcs.Credential{}, vcs.ErrNotAccessible
	}
	if err := c.verifyAccess(ctx, &p); err != nil {
		return vcs.Credential{}, err
	}
	allowed, err := c.projectForkAllowed(ctx, &p)
	if err != nil {
		return vcs.Credential{}, err
	}
	if !allowed {
		return vcs.Credential{}, vcs.ErrNotAccessible
	}
	return vcs.Credential{Value: c.token}, nil
}

// Release does not revoke a shared worker token.
func (*Client) Release(context.Context, vcs.Credential) error { return nil }

// Discard does not revoke a shared worker token.
func (*Client) Discard(context.Context, vcs.Credential) {}
