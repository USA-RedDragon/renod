package github_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

func TestRunCredentials(t *testing.T) {
	t.Parallel()
	const value = "example"
	const endpoint = "https://api.example.org/"
	platform := github.Platform(endpoint)
	if platform.Name != "github" || platform.Endpoint != endpoint || platform.Deadline != time.Hour {
		t.Fatalf("platform: %+v", platform)
	}
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			switch r.URL.Path {
			case "/repos/example-org/app/installation":
				_, _ = w.WriteString(`{"id":7}`)
			case "/app/installations/7/access_tokens":
				_, _ = w.WriteString(`{"token":"example"}`)
			case revokePath:
				calls++
				if r.Header.Get("Authorization") != "Bearer example" {
					t.Error("wrong stored credential")
				}
				w.WriteHeader(http.StatusUnauthorized)
			default:
				t.Errorf("unexpected path %q", r.URL.Path)
			}
			return w.Result(), nil
		})
		c := newRevoker(t, endpoint, &http.Client{Transport: transport})
		grant, err := c.Acquire(t.Context(), "example-org/app")
		if err != nil || grant.Value != value || grant.ExpiresBy != time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano) {
			t.Fatalf("bad credential or expiry: %v", err)
		}
		for _, g := range []vcs.Credential{grant, {Value: value}, {Value: value, ExpiresBy: "malformed"}} {
			if err := c.Release(t.Context(), g); err != nil {
				t.Fatal(err)
			}
		}
		if calls != 3 {
			t.Fatal("missing release for active or unknown lifetime")
		}
		time.Sleep(time.Hour)
		if err := c.Release(t.Context(), grant); err != nil || calls != 3 {
			t.Fatal("revoked expired credential")
		}
	})
}
