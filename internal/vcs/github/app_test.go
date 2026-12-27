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

func TestAppBotID(t *testing.T) {
	t.Parallel()
	const appMetadata = `{"id":42,"slug":"alice"}`
	key, text := newKey(t)
	for _, tt := range []struct {
		name, app, bot string
		want           int64
	}{
		{"bot user ID is distinct from App ID", appMetadata, `{"id":918,"login":"alice[bot]","type":"Bot"}`, 918},
		{"App ID does not match", `{"id":133,"slug":"alice"}`, "", 0},
		{"App slug is missing", `{"id":42}`, "", 0},
		{"bot ID is missing", appMetadata, `{"login":"alice[bot]","type":"Bot"}`, 0},
		{"bot login does not match", appMetadata, `{"id":919,"login":"mallory[bot]","type":"Bot"}`, 0},
		{"account is not a bot", appMetadata, `{"id":918,"login":"alice[bot]","type":"User"}`, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/v3/app", func(w http.ResponseWriter, r *http.Request) {
				checkJWT(t, &key.PublicKey, r)
				fmt.Fprint(w, tt.app)
			})
			mux.HandleFunc("POST /api/v3/app/installations/23/access_tokens", func(w http.ResponseWriter, r *http.Request) {
				checkJWT(t, &key.PublicKey, r)
				var in struct{ Permissions map[string]string }
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil || tt.bot == "" || len(in.Permissions) != 1 || in.Permissions["metadata"] != "read" {
					t.Errorf("unexpected identity token request: permissions %v, error %v", in.Permissions, err)
				}
				fmt.Fprintf(w, `{"token":%q}`, sampleToken)
			})
			mux.HandleFunc("DELETE /api/v3"+revokePath, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			mux.HandleFunc("GET /api/v3/users/alice[bot]", func(w http.ResponseWriter, r *http.Request) {
				if tt.bot == "" || r.Header.Get("Authorization") != "Bearer "+sampleToken {
					t.Error("unexpected bot user lookup or authorization")
				}
				fmt.Fprint(w, tt.bot)
			})
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			c, err := github.New(srv.URL+"/api/v3/", 42, text, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.AppBotID(t.Context(), 23)
			if got != tt.want || (err != nil) != (tt.want == 0) {
				t.Errorf("bot user ID = %d, err = %v; want ID %d", got, err, tt.want)
			}
		})
	}
}
func TestAppBotLookupWaitHonorsContext(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			close(started)
			<-release
			return nil, r.Context().Err()
		})
		c, err := github.New("https://api.example.com", 42, text, &http.Client{Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		firstCtx, stopFirst := context.WithCancel(t.Context())
		firstDone := make(chan error, 1)
		go func() {
			_, err := c.AppBotID(firstCtx, 23)
			firstDone <- err
		}()
		defer func() {
			stopFirst()
			close(release)
			if err := <-firstDone; !errors.Is(err, context.Canceled) {
				t.Errorf("first lookup: %v, want context canceled", err)
			}
		}()
		<-started
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		if _, err := c.AppBotID(ctx, 23); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Errorf("waiting lookup ended after %v with %v, want deadline exceeded after 1s", time.Since(start), err)
		}
	})
}
