package github_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

func TestInstallationRepositories(t *testing.T) {
	t.Parallel()
	key, text := newKey(t)
	mux := http.NewServeMux()
	mux.HandleFunc("DELETE "+revokePath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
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

func TestRepositoriesRetainsSuccessfulPages(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	tests := []struct {
		name     string
		failPath string
	}{
		{name: "installation listing", failPath: "/app/installations"},
		{name: "repository listing", failPath: "/installation/repositories"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tt.failPath && r.URL.Query().Get("page") == "2" {
					http.Error(w, "second page unavailable", http.StatusBadGateway)
					return
				}
				if r.URL.Path == tt.failPath {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
				}
				switch r.URL.Path {
				case "/app/installations":
					fmt.Fprint(w, `[{"id":7}]`)
				case "/app/installations/7/access_tokens":
					fmt.Fprint(w, `{"token":"metadata-token"}`)
				case revokePath:
					w.WriteHeader(http.StatusNoContent)
				case "/installation/repositories":
					fmt.Fprint(w, `{"repositories":[{"id":58,"full_name":"example-org/alice"}]}`)
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(srv.Close)
			c, err := github.New(srv.URL, 42, text, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			repos, err := c.Repositories(t.Context())
			if len(repos) != 1 || repos[0].FullName != "example-org/alice" {
				t.Errorf("repositories = %+v, want example-org/alice", repos)
			}
			var status *github.StatusError
			if !errors.As(err, &status) || status.Status != http.StatusBadGateway || status.Path != tt.failPath+"?page=2" {
				t.Errorf("got %v, want the second-page error from %s", err, tt.failPath)
			}
		})
	}
}

func TestRepositoriesStopsAfterRateLimit(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	tests := []struct {
		name          string
		status        int
		retryAfter    string
		remaining     string
		message       string
		wantContinued bool
	}{
		{name: "secondary limit", status: http.StatusForbidden, retryAfter: "120"},
		{name: "secondary limit without retry-after", status: http.StatusForbidden, message: "You have exceeded a secondary rate limit"},
		{name: "primary limit", status: http.StatusForbidden, remaining: "0"},
		{name: "too many requests", status: http.StatusTooManyRequests},
		{name: "plain forbidden", status: http.StatusForbidden, wantContinued: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mux := http.NewServeMux()
			mux.HandleFunc("DELETE "+revokePath, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			mux.HandleFunc("GET /app/installations", func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `[{"id":7},{"id":8}]`)
			})
			mux.HandleFunc("POST /app/installations/7/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				if tt.remaining != "" {
					w.Header().Set("X-RateLimit-Remaining", tt.remaining)
				}
				http.Error(w, tt.message, tt.status)
			})
			mux.HandleFunc("POST /app/installations/8/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
				if !tt.wantContinued {
					t.Error("minted another token while rate limited")
				}
				fmt.Fprint(w, `{"token":"second-installation-token"}`)
			})
			mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `{"repositories":[{"id":59,"full_name":"example-org/mallory"}]}`)
			})
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			c, err := github.New(srv.URL, 42, text, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			repos, err := c.Repositories(t.Context())
			if (len(repos) == 1) != tt.wantContinued {
				t.Errorf("repositories = %+v, continued = %t", repos, tt.wantContinued)
			}
			var status *github.StatusError
			if !errors.As(err, &status) || status.Status != tt.status || status.RetryAfter != tt.retryAfter {
				t.Errorf("got %v, want status %d with Retry-After %q", err, tt.status, tt.retryAfter)
			}
		})
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRepositoriesRefreshesAppJWT(t *testing.T) {
	t.Parallel()
	key, text := newKey(t)
	synctest.Test(t, func(t *testing.T) {
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			recorder := httptest.NewRecorder()
			checkJWT(t, &key.PublicKey, r)
			if r.URL.Query().Get("page") == "1" {
				<-time.After(10 * time.Minute)
				recorder.Header().Set("Link", `<?page=2>; rel="next"`)
			}
			fmt.Fprint(recorder, `[]`)
			resp := recorder.Result()
			resp.Request = r
			return resp, nil
		})
		c, err := github.New("https://api.example.com", 42, text, &http.Client{Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Repositories(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRepositories(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	mux := http.NewServeMux()
	mux.HandleFunc("DELETE "+revokePath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /app/installations", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("after") == "next-installation" {
			fmt.Fprint(w, `[{"id":3}]`)
			return
		}
		w.Header().Set("Link", `<?after=next-installation>; rel="next"`)
		fmt.Fprint(w, `[{"id":1},{"id":2,"suspended_at":"2026-01-01T00:00:00Z"}]`)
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
		count := 1
		if r.URL.Query().Get("page") == "2" {
			count = 5
		} else {
			w.Header().Set("Link", fmt.Sprintf(`<http://%s/installation/repositories?per_page=100&page=2>; rel="next", <http://%s/installation/repositories?per_page=100&page=2>; rel="last"`, r.Host, r.Host))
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
	if len(repos) != 6 {
		t.Errorf("got %d repositories, want 6", len(repos))
	}
	var status *github.StatusError
	if !errors.As(err, &status) || status.Status != http.StatusInternalServerError {
		t.Errorf("got %v, want the error of installation 3", err)
	}
}
