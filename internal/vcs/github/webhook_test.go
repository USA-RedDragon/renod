package github_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const (
	ping              = "ping"
	installationEvent = "installation"
	repoA             = "example-org/a"
	secret            = "example-secret"
	ownerGlob         = "example-org/*"
	webhookPath       = "/webhook"
	eventHeader       = "X-GitHub-Event"
	signatureHeader   = "X-Hub-Signature-256"
	app               = "example-org/app"
	repo              = `"repository":{"full_name":"example-org/app","default_branch":"main"}`
	push              = "push"
	issues            = "issues"
	human             = `"sender":` + humanActor
	bot               = `"sender":` + appActor
)

func sign(key, body string) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func signedRequest(ctx context.Context, event, body string) *http.Request {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, webhookPath, strings.NewReader(body))
	r.Header.Set(eventHeader, event)
	r.Header.Set(signatureHeader, sign(secret, body))
	return r
}

func deliver(t *testing.T, event, body, signature string, enqueueErr error) (int, []string, *metrics.Metrics) {
	t.Helper()
	var queued []string
	m := metrics.New(prometheus.NewRegistry())
	h := newHandler(filter.New([]string{ownerGlob}, true), func(_ context.Context, name string) error {
		queued = append(queued, name)
		return enqueueErr
	}, m, func(context.Context, int64) ([]github.Repository, error) {
		return []github.Repository{
			{ID: 1, FullName: repoA}, {ID: 2, FullName: "mallory/b"}, {ID: 3, FullName: "example-org/c"},
		}, nil
	}, github.Webhook{AppBotID: func(context.Context, int64) (int64, error) { return appUserID, nil }})
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, webhookPath, strings.NewReader(body))
	r.Header.Set(eventHeader, event)
	if signature != "" {
		r.Header.Set(signatureHeader, signature)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code, queued, m
}

func TestKnownSignature(t *testing.T) {
	t.Parallel()
	// The example from GitHub's documentation on validating deliveries.
	const want = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17"
	if got := sign("It's a Secret to Everybody", "Hello, World!"); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestSignature(t *testing.T) {
	t.Parallel()
	body := `{"ref":"refs/heads/main",` + repo + `}`
	tests := []struct {
		name, signature string
		want            int
	}{
		{"good", sign(secret, body), http.StatusAccepted},
		{"missing", "", http.StatusUnauthorized},
		{"other secret", sign("other", body), http.StatusUnauthorized},
		{"other body", sign(secret, body+" "), http.StatusUnauthorized},
		{"no prefix", strings.TrimPrefix(sign(secret, body), "sha256="), http.StatusUnauthorized},
		{"empty digest", "sha256=", http.StatusUnauthorized},
		{"not hex", "sha256=zz", http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			code, queued, m := deliver(t, push, body, tt.signature, nil)
			if code != tt.want {
				t.Errorf("status %d, want %d", code, tt.want)
			}
			rejected := tt.want == http.StatusUnauthorized
			if rejected == (len(queued) > 0) {
				t.Errorf("queued %q", queued)
			}
			if got := testutil.ToFloat64(m.SignatureFailures) == 1; got != rejected {
				t.Errorf("signature failure counted: %v, want %v", got, rejected)
			}
		})
	}
}

func TestEvents(t *testing.T) {
	t.Parallel()
	const (
		bodyChange  = `"changes":{"body":{"from":"old"}}`
		dashboard   = `"issue":{"user":` + appActor + `}`
		pushMain    = `"ref":"refs/heads/main"`
		edited      = `"action":"edited"`
		pullRequest = "pull_request"
		renovatePR  = `"pull_request":{"head":{"ref":"renovate/go-1.x"}}`
	)
	tests := []struct {
		name, event string
		fields      []string
		want        []string
	}{
		{"push to the default branch", push, []string{pushMain, repo}, []string{app}},
		{"push to another branch", push, []string{`"ref":"refs/heads/topic"`, repo}, nil},
		{"push of a tag named main", push, []string{`"ref":"refs/tags/main"`, repo}, nil},
		{"deleted branch", push, []string{pushMain, `"deleted":true`, repo}, nil},
		{"push without a repository", push, []string{`"ref":"refs/heads/"`}, nil},
		{"push to an archived repository", push, []string{pushMain, `"repository":{"full_name":"example-org/app","default_branch":"main","archived":true}`}, nil},
		{"push to another owner", push, []string{pushMain, `"repository":{"full_name":"mallory/app","default_branch":"main"}`}, nil},
		{"dashboard checkbox", issues, []string{edited, repo, human, bodyChange, dashboard}, []string{app}},
		{"dashboard edited by a bot", issues, []string{edited, repo, bot, bodyChange, dashboard}, nil},
		{"issue of a person", issues, []string{edited, repo, human, bodyChange, `"issue":{"user":{"type":"User"}}`}, nil},
		{"dashboard title", issues, []string{edited, repo, human, `"changes":{"title":{"from":"old"}}`, dashboard}, nil},
		{"dashboard opened", issues, []string{`"action":"opened"`, repo, human, dashboard}, nil},
		{"pull request checkbox", pullRequest, []string{edited, repo, human, bodyChange, renovatePR}, []string{app}},
		{"pull request closed", pullRequest, []string{`"action":"closed"`, repo, human, renovatePR}, []string{app}},
		{"pull request edited by a bot", pullRequest, []string{edited, repo, bot, bodyChange, renovatePR}, nil},
		{"pull request of a person", pullRequest, []string{`"action":"closed"`, repo, human, `"pull_request":{"head":{"ref":"topic"}}`}, nil},
		{"installed", installationEvent, []string{`"action":"created"`, installed, `"repositories":[{"id":1,"full_name":"example-org/a"},{"id":2,"full_name":"mallory/b"},{"id":3,"full_name":"example-org/c"}]`}, []string{repoA, "example-org/c"}},
		{"uninstalled", installationEvent, []string{`"action":"deleted"`, `"repositories":[{"full_name":"example-org/a"}]`}, nil},
		{"repository added", "installation_repositories", []string{`"action":"added"`, installed, `"repositories_added":[{"id":1,"full_name":"example-org/a"}]`}, []string{repoA}},
		{ping, ping, []string{`"zen":"example"`}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			body := "{" + strings.Join(tt.fields, ",") + "}"
			code, queued, _ := deliver(t, tt.event, body, sign(secret, body), nil)
			if !slices.Equal(queued, tt.want) {
				t.Errorf("queued %q, want %q", queued, tt.want)
			}
			want := http.StatusNoContent
			if len(tt.want) > 0 {
				want = http.StatusAccepted
			}
			if code != want {
				t.Errorf("status %d, want %d", code, want)
			}
		})
	}
}

func TestUnknownEventMetricsCardinality(t *testing.T) {
	t.Parallel()
	const body = `{"zen":"example"}`
	m := metrics.New(prometheus.NewRegistry())
	h := newHandler(filter.New(nil, true), nil, m, nil, github.Webhook{})
	for _, event := range []string{"example_event", "another_example_event"} {
		r := signedRequest(t.Context(), event, body)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Errorf("%s: status %d, want %d", event, w.Code, http.StatusNoContent)
		}
	}
	if got := testutil.CollectAndCount(m.Deliveries); got != 1 {
		t.Fatalf("got %d delivery series for unknown events, want 1", got)
	}
	if got := testutil.ToFloat64(m.Deliveries.WithLabelValues("other", "ignored")); got != 2 {
		t.Errorf("got %v deliveries under other, want 2", got)
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()
	if code, _, _ := deliver(t, push, "{", sign(secret, "{"), nil); code != http.StatusBadRequest {
		t.Errorf("bad JSON: status %d", code)
	}
	body := `{"ref":"refs/heads/main",` + repo + `}`
	if code, _, _ := deliver(t, push, body, sign(secret, body), errors.New("down")); code != http.StatusInternalServerError {
		t.Errorf("failed enqueue: status %d", code)
	}
}

func newHandler(f *filter.Filter, enqueue webhook.EnqueueFunc, m *metrics.Metrics, list func(context.Context, int64) ([]github.Repository, error), options github.Webhook) *webhook.Handler {
	options.Secret = []byte(secret)
	options.Filter = f
	options.List = list
	return webhook.New(&options, enqueue, m)
}
