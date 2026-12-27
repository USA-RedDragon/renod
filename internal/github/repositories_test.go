package github_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/github"
)

func TestRepositories(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /app/installations", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `[{"id":1},{"id":2,"suspended_at":"2026-01-01T00:00:00Z"},{"id":3}]`)
	})
	mux.HandleFunc("POST /app/installations/1/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"token":"one"}`)
	})
	mux.HandleFunc("POST /app/installations/2/access_tokens", func(http.ResponseWriter, *http.Request) {
		t.Error("asked for a token of a suspended installation")
	})
	mux.HandleFunc("POST /app/installations/3/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "broken", http.StatusInternalServerError)
	})
	mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer one" {
			t.Errorf("authorization %q", got)
		}
		count := 100
		if r.URL.Query().Get("page") == "2" {
			count = 5
		}
		repos := make([]github.Repository, count)
		for i := range repos {
			repos[i].FullName = fmt.Sprintf("example-org/p%s-%d", r.URL.Query().Get("page"), i)
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"repositories": repos}); err != nil {
			t.Error(err)
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c, err := github.New(srv.URL, 42, text, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	repos, err := c.Repositories(t.Context())
	if len(repos) != 105 {
		t.Errorf("got %d repositories, want 105", len(repos))
	}
	var status *github.StatusError
	if !errors.As(err, &status) || status.Status != http.StatusInternalServerError {
		t.Errorf("got %v, want the error of installation 3", err)
	}
}
