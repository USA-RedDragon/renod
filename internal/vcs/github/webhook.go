package github

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
)

const (
	appLookupTimeout = 4 * time.Second
	signaturePrefix  = "sha256="
	branchPrefix     = "renovate/"
	botType          = "Bot"
	eventPush        = "push"
	eventIssues      = "issues"
	eventPull        = "pull_request"
	eventInstall     = "installation"
	eventRepoAccess  = "installation_repositories"
	actionCreated    = "created"
)

// Webhook authenticates and classifies GitHub App deliveries.
type Webhook struct {
	Secret     string
	Filter     *filter.Filter
	List       func(context.Context, int64) ([]Repository, error)
	AppBotID   func(context.Context, int64) (int64, error)
	IgnoreBots bool
}

type user struct {
	ID   int64  `json:"id"`
	Type string `json:"type"`
}

type payload struct {
	Action     string     `json:"action"`
	Ref        string     `json:"ref"`
	Deleted    bool       `json:"deleted"`
	Repository Repository `json:"repository"`
	Sender     user       `json:"sender"`
	Changes    struct {
		Body *struct{} `json:"body"`
	} `json:"changes"`
	Issue struct {
		User user `json:"user"`
	} `json:"issue"`
	PullRequest struct {
		Head struct {
			Ref string `json:"ref"`
		} `json:"head"`
	} `json:"pull_request"`
	Installation struct {
		ID int64 `json:"id"`
	} `json:"installation"`
	Repositories      []Repository `json:"repositories"`
	RepositoriesAdded []Repository `json:"repositories_added"`
}

func signature(headers []string) ([sha256.Size]byte, bool) {
	var got [sha256.Size]byte
	if len(headers) != 1 {
		return got, false
	}
	text, ok := strings.CutPrefix(headers[0], signaturePrefix)
	if !ok || len(text) != hex.EncodedLen(len(got)) {
		return got, false
	}
	_, err := hex.Decode(got[:], []byte(text))
	return got, err == nil
}

type delivery struct {
	webhook   *Webhook
	event     string
	signature [sha256.Size]byte
	payload   payload
}

// Preflight rejects malformed signature headers before the body is read.
func (h *Webhook) Preflight(headers http.Header) (webhook.Delivery, bool) {
	got, ok := signature(headers.Values("X-Hub-Signature-256"))
	if !ok {
		return nil, false
	}
	return &delivery{webhook: h, event: eventLabel(headers.Get("X-GitHub-Event")), signature: got}, true
}

func (d *delivery) Decode(body []byte) (string, error) {
	mac := hmac.New(sha256.New, []byte(d.webhook.Secret))
	mac.Write(body)
	var digest [sha256.Size]byte
	if !hmac.Equal(d.signature[:], mac.Sum(digest[:0])) {
		return "", webhook.ErrSignature
	}
	if err := json.Unmarshal(body, &d.payload); err != nil {
		return d.event, webhook.InvalidError("the payload is not JSON")
	}
	return d.event, nil
}

// targets returns candidate repositories before filter and actor checks.
func targets(event string, p *payload) []Repository {
	repo := []Repository{p.Repository}
	switch event {
	case eventPush:
		if !p.Deleted && p.Repository.DefaultBranch != "" && p.Ref == "refs/heads/"+p.Repository.DefaultBranch {
			return repo
		}
	case eventIssues:
		if p.Action == "edited" && p.Changes.Body != nil && p.Issue.User.ID > 0 && (p.Issue.User.Type == "" || p.Issue.User.Type == botType) {
			return repo
		}
	case eventPull:
		if !strings.HasPrefix(p.PullRequest.Head.Ref, branchPrefix) {
			return nil
		}
		if p.Action == "closed" || (p.Action == "edited" && p.Changes.Body != nil) {
			return repo
		}
	case eventInstall:
		if p.Action == actionCreated {
			return p.Repositories
		}
	case eventRepoAccess:
		if p.Action == "added" {
			return p.RepositoriesAdded
		}
	}
	return nil
}

func (h *Webhook) installedTargets(ctx context.Context, id int64, targets []Repository) ([]Repository, error) {
	current, err := h.List(ctx, id)
	if err != nil {
		return nil, err
	}
	if targets == nil {
		return current, nil
	}
	byID := make(map[int64]Repository, len(current))
	for _, repo := range current {
		byID[repo.ID] = repo
	}
	selected := make([]Repository, 0, len(targets))
	for _, repo := range targets {
		if current, ok := byID[repo.ID]; ok && repo.ID != 0 {
			selected = append(selected, current)
		}
	}
	return selected, nil
}

func eventLabel(event string) string {
	switch event {
	case eventPush, eventIssues, eventPull, eventInstall, eventRepoAccess, "ping":
		return event
	default:
		return "other"
	}
}

func (d *delivery) Repositories(ctx context.Context) ([]string, error) {
	h, event, p := d.webhook, d.event, &d.payload
	repos := targets(event, p)
	if (event == eventInstall && p.Action == actionCreated) || (event == eventRepoAccess && len(repos) > 0) {
		if p.Installation.ID <= 0 {
			return nil, webhook.InvalidError("missing installation ID")
		}
		current, err := h.installedTargets(ctx, p.Installation.ID, repos)
		if err != nil {
			slog.Error("Failed to load installation repositories", "installation", p.Installation.ID, "error", err)
			return nil, webhook.UpstreamError("failed to load installation repositories")
		}
		repos = current
	}
	if len(repos) > 0 && (event == eventIssues || event == eventPull) {
		allowed, err := h.editAllowed(ctx, event, p)
		if err != nil {
			slog.WarnContext(ctx, "Cannot classify webhook edit without the GitHub App bot ID", "event", event, "installation", p.Installation.ID, "error", err)
			return nil, webhook.UnavailableError("GitHub App bot identity unavailable")
		}
		if !allowed {
			return nil, nil
		}
	}
	names := make([]string, 0, len(repos))
	for i := 0; i < len(repos) && ctx.Err() == nil; i++ {
		repo := repos[i]
		if h.Filter.Match(repo.metadata()) {
			names = append(names, repo.FullName)
		}
	}
	return names, nil
}

func (h *Webhook) editAllowed(ctx context.Context, event string, p *payload) (bool, error) {
	if p.Sender.ID <= 0 || !h.Filter.Match(p.Repository.metadata()) || (h.IgnoreBots && p.Sender.Type == botType) {
		return false, nil
	}
	if h.AppBotID == nil {
		return false, errors.New("no App bot identity resolver")
	}
	lookupCtx, cancel := context.WithTimeout(ctx, appLookupTimeout)
	defer cancel()
	id, err := h.AppBotID(lookupCtx, p.Installation.ID)
	if err != nil {
		return false, err
	}
	if id <= 0 {
		return false, errors.New("invalid App bot user ID")
	}
	return p.Sender.ID != id && (event != eventIssues || p.Issue.User.ID == id), nil
}
