// Package webhook receives GitHub webhook deliveries and queues runs for them.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
)

const deliveryTimeout = 7 * time.Second

const (
	// GitHub caps payloads at 25 MB.
	maxBody         = 25 << 20
	signaturePrefix = "sha256="
	branchPrefix    = "renovate/"
	botType         = "Bot"
	eventPush       = "push"
	eventIssues     = "issues"
	eventPull       = "pull_request"
	eventInstall    = "installation"
	eventRepoAccess = "installation_repositories"
	actionCreated   = "created"

	resultQueued     = "queued"
	resultIgnored    = "ignored"
	resultInvalid    = "invalid"
	resultFailed     = "failed"
	deliveryCanceled = "delivery canceled before all runs were queued"
)

// EnqueueFunc queues a run for the repository with the given owner/name.
type EnqueueFunc func(ctx context.Context, fullName string) error

// Handler is the webhook endpoint.
type Handler struct {
	list    func(context.Context, int64) ([]github.Repository, error)
	secret  []byte
	filter  *filter.Filter
	enqueue EnqueueFunc
	metrics *metrics.Metrics
}

// New returns a handler that accepts deliveries signed with secret.
func New(secret string, f *filter.Filter, enqueue EnqueueFunc, m *metrics.Metrics, list func(context.Context, int64) ([]github.Repository, error)) *Handler {
	return &Handler{secret: []byte(secret), filter: f, enqueue: enqueue, metrics: m, list: list}
}

type user struct {
	Type string `json:"type"`
}

type payload struct {
	Action     string            `json:"action"`
	Ref        string            `json:"ref"`
	Deleted    bool              `json:"deleted"`
	Repository github.Repository `json:"repository"`
	Sender     user              `json:"sender"`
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
	Repositories      []github.Repository `json:"repositories"`
	RepositoriesAdded []github.Repository `json:"repositories_added"`
}

func (h *Handler) verify(body []byte, header string) bool {
	text, ok := strings.CutPrefix(header, signaturePrefix)
	if !ok {
		return false
	}
	got, err := hex.DecodeString(text)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, h.secret)
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

// targets returns the repositories that a delivery asks to run on. Renovate
// edits its own issues and pull requests during a run, so edits by bots are
// skipped: they would start another run each time.
func targets(event string, p *payload) []github.Repository {
	repo := []github.Repository{p.Repository}
	human := p.Sender.Type != botType
	switch event {
	case eventPush:
		if !p.Deleted && p.Repository.DefaultBranch != "" && p.Ref == "refs/heads/"+p.Repository.DefaultBranch {
			return repo
		}
	case eventIssues:
		if p.Action == "edited" && human && p.Changes.Body != nil && p.Issue.User.Type == botType {
			return repo
		}
	case eventPull:
		if !human || !strings.HasPrefix(p.PullRequest.Head.Ref, branchPrefix) {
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

func (h *Handler) installedTargets(ctx context.Context, id int64, targets []github.Repository) ([]github.Repository, error) {
	current, err := h.list(ctx, id)
	if err != nil {
		return nil, err
	}
	if targets == nil {
		return current, nil
	}
	byID := make(map[int64]github.Repository, len(current))
	for _, repo := range current {
		byID[repo.ID] = repo
	}
	selected := make([]github.Repository, 0, len(targets))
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

func readBody(w http.ResponseWriter, r *http.Request, deadline time.Time) ([]byte, bool) {
	if err := http.NewResponseController(w).SetReadDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "cannot set payload read deadline", http.StatusServiceUnavailable)
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var tooLarge *http.MaxBytesError
	switch {
	case err == nil:
		return body, true
	case errors.As(err, &tooLarge):
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
	case errors.Is(err, os.ErrDeadlineExceeded):
		http.Error(w, "timed out reading the payload", http.StatusServiceUnavailable)
	default:
		http.Error(w, "cannot read the payload", http.StatusBadRequest)
	}
	return nil, false
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), deliveryTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	body, ok := readBody(w, r, deadline)
	if !ok {
		return
	}
	if !h.verify(body, r.Header.Get("X-Hub-Signature-256")) {
		h.metrics.SignatureFailures.Inc()
		slog.Warn("Rejected a webhook delivery with a missing or wrong signature")
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}

	event := eventLabel(r.Header.Get("X-GitHub-Event"))
	count := func(result string) { h.metrics.Deliveries.WithLabelValues(event, result).Inc() }

	var p payload
	if err := json.Unmarshal(body, &p); err != nil {
		count(resultInvalid)
		http.Error(w, "the payload is not JSON", http.StatusBadRequest)
		return
	}
	repos := targets(event, &p)
	if (event == eventInstall && p.Action == actionCreated) || (event == eventRepoAccess && len(repos) > 0) {
		var ok bool
		repos, ok = h.loadInstallation(ctx, w, p.Installation.ID, repos, count)
		if !ok {
			return
		}
	}
	h.enqueueAll(ctx, w, event, repos, count)
}

func (h *Handler) loadInstallation(ctx context.Context, w http.ResponseWriter, id int64, repos []github.Repository, count func(string)) ([]github.Repository, bool) {
	if id <= 0 {
		count(resultInvalid)
		http.Error(w, "missing installation ID", http.StatusBadRequest)
		return nil, false
	}
	current, err := h.installedTargets(ctx, id, repos)
	if err == nil {
		return current, true
	}
	slog.Error("Failed to load installation repositories", "installation", id, "error", err)
	count(resultFailed)
	if ctx.Err() != nil {
		http.Error(w, deliveryCanceled, http.StatusServiceUnavailable)
	} else {
		http.Error(w, "failed to load installation repositories", http.StatusBadGateway)
	}
	return nil, false
}

func (h *Handler) enqueueAll(ctx context.Context, w http.ResponseWriter, event string, repos []github.Repository, count func(string)) {
	queued, failed := 0, 0
	for _, repo := range repos {
		if ctx.Err() != nil {
			break
		}
		if !h.filter.Match(repo) {
			continue
		}
		if err := h.enqueue(ctx, repo.FullName); err != nil {
			slog.Error("Failed to queue a run", "repository", repo.FullName, "event", event, "error", err)
			failed++
			continue
		}
		queued++
	}
	switch {
	case ctx.Err() != nil:
		count(resultFailed)
		http.Error(w, deliveryCanceled, http.StatusServiceUnavailable)
	case failed > 0:
		count(resultFailed)
		http.Error(w, "failed to queue a run", http.StatusInternalServerError)
	case queued > 0:
		count(resultQueued)
		w.WriteHeader(http.StatusAccepted)
	default:
		count(resultIgnored)
		w.WriteHeader(http.StatusNoContent)
	}
}
