package github_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/github"
)

func TestInstallationRepositories(t *testing.T) {
	t.Parallel()
	key, text := newKey(t)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /app/installations/7/access_tokens", func(w http.ResponseWriter, r *http.Request) {
		checkJWT(t, &key.PublicKey, r)
		var in struct {
			Repositories []string
			Permissions  map[string]string
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
		}
		if len(in.Repositories) != 0 || len(in.Permissions) != 1 || in.Permissions["metadata"] != "read" {
			t.Errorf("unexpected token scope: %+v", in)
		}
		fmt.Fprint(w, `{"token":"metadata-token"}`)
	})
	mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer metadata-token" {
			t.Errorf("authorization %q", got)
		}
		fmt.Fprint(w, `{"repositories":[{"id":58,"full_name":"example-org/alice","default_branch":"main","archived":true,"fork":true}]}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c, err := github.New(srv.URL, 42, text, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	lister, ok := any(c).(interface {
		InstallationRepositories(context.Context, int64) ([]github.Repository, error)
	})
	if !ok {
		t.Fatal("client cannot list one installation")
	}
	repos, err := lister.InstallationRepositories(t.Context(), 7)
	if err != nil || len(repos) != 1 {
		t.Fatalf("repositories = %+v, err = %v", repos, err)
	}
	repo := repos[0]
	raw, err := json.Marshal(repo)
	if err != nil {
		t.Fatal(err)
	}
	var fields struct{ ID int64 }
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if fields.ID != 58 || repo.FullName != "example-org/alice" || repo.DefaultBranch != "main" || !repo.Archived || !repo.Fork {
		t.Errorf("incomplete repository metadata: %+v", repo)
	}
}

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
