package gitea_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitea"
)

const (
	lib        = "example-org/library"
	token      = "fixture-pat"
	hookKey    = "fixture-hmac"
	apiRoot    = "/forge/api/v1"
	userPath   = apiRoot + "/user"
	reposPath  = userPath + "/repos"
	detailPath = apiRoot + "/repos/" + lib
)

func metadata(root, name string, id int) string {
	return fmt.Sprintf(`{"id":%d,"full_name":%q,"clone_url":%q,"fork":false,"archived":false,"empty":false,"mirror":false,"has_pull_requests":true,"permissions":{"pull":true,"push":true}}`, id, name, root+"/"+name+".git")
}

func client(t *testing.T, handle func(http.ResponseWriter, *http.Request, string)) *forgeapi.Client {
	t.Helper()
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "token "+token || r.Method != http.MethodGet {
			t.Error("unexpected API request")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == userPath {
			fmt.Fprint(w, `{"id":7}`)
			return
		}
		handle(w, r, "https://"+r.Host+"/forge")
	}))
	t.Cleanup(s.Close)
	c := gitea.Protocol().New(s.URL+"/forge/", token, hookKey, filter.NewWithNames([]string{"example-org/*"}, false, gitea.Protocol().Names()), s.Client())
	if id, err := c.Identify(t.Context()); err != nil || id != 7 {
		t.Fatalf("identity: %d %v", id, err)
	}
	return c
}

func TestInventory(t *testing.T) {
	t.Parallel()
	c := client(t, func(w http.ResponseWriter, r *http.Request, root string) {
		if r.URL.Path != reposPath {
			t.Error(r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("X-Total-Count", "2")
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprintf(w, "[%s]", metadata(root, lib, 1))
		case "2":
			fmt.Fprintf(w, "[%s]", metadata(root, "example-org/app", 2))
		default:
			t.Error("unexpected page")
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	repos, err := c.Repositories(t.Context())
	if err != nil || len(repos) != 2 || repos[0].FullName != lib || repos[1].FullName != "example-org/app" {
		t.Fatalf("inventory = %v, %v", repos, err)
	}
}

func TestSharedCredential(t *testing.T) {
	t.Parallel()
	c := client(t, func(w http.ResponseWriter, r *http.Request, root string) {
		if r.URL.Path != detailPath {
			t.Errorf("unexpected API call %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, metadata(root, lib, 1))
	})
	ctx := t.Context()
	a, err := c.Acquire(ctx, lib)
	if err != nil || a.Value != token || a.ExpiresBy != "" {
		t.Fatalf("invalid shared credential: %v", err)
	}
	b, err := c.Acquire(ctx, lib)
	if err != nil || b != a {
		t.Fatalf("overlap: %v", err)
	}
	if err = c.Release(ctx, a); err != nil {
		t.Fatal(err)
	}
	c.Discard(ctx, b)
	if _, err = c.Acquire(ctx, "excluded/app"); !errors.Is(err, vcs.ErrNotAccessible) {
		t.Error("outside allowlist")
	}
}

func TestAccess(t *testing.T) {
	t.Parallel()
	for _, status := range []int{301, 401, 403, 404, 429, 500} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			c := client(t, func(w http.ResponseWriter, r *http.Request, _ string) {
				if r.URL.Path != detailPath {
					t.Error("redirect followed")
				}
				w.Header().Set("Location", "/forward")
				w.WriteHeader(status)
				fmt.Fprint(w, token)
			})
			_, err := c.Acquire(t.Context(), lib)
			if err == nil || strings.Contains(err.Error(), token) || errors.Is(err, vcs.ErrNotAccessible) != (status == 404) {
				t.Errorf("wrong error for status %d", status)
			}
		})
	}
}
