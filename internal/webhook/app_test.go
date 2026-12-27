package webhook_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	appUserID  = 918
	appActor   = `{"id":918,"type":"Bot","login":"alice-renamed[bot]"}`
	otherBot   = `{"id":919,"type":"Bot","login":"mallory[bot]"}`
	humanActor = `{"id":42,"type":"User","login":"alice"}`
	appSlug    = `{"id":42,"slug":"alice"}`
	appBotUser = `{"id":918,"type":"Bot","login":"alice[bot]"}`
)

func issueEdit(sender, author string) string {
	return `{"action":"edited","changes":{"body":{"from":"old"}},"sender":` + sender + `,"issue":{"user":` + author + `},` + installed + `,` + repo + `}`
}

func prDelivery(action, sender string) string {
	return `{"action":"` + action + `","changes":{"body":{"from":"old"}},"sender":` + sender + `,"pull_request":{"head":{"ref":"renovate/go-1.x"},"user":` + otherBot + `},` + installed + `,` + repo + `}`
}

func newBotHandler(t *testing.T, offline *atomic.Bool, lookups *atomic.Int32, ignoreBots bool) *webhook.Handler {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	text := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /app", func(w http.ResponseWriter, _ *http.Request) {
		lookups.Add(1)
		if offline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, appSlug)
	})
	mux.HandleFunc("POST /app/installations/23/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"token":"example-metadata-token"}`)
	})
	mux.HandleFunc("DELETE /installation/token", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /users/alice[bot]", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer example-metadata-token" {
			t.Error("user lookup did not use the installation token")
		}
		fmt.Fprint(w, appBotUser)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client, err := github.New(srv.URL, 42, string(text), srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return webhook.New(secret, filter.New([]string{ownerGlob}, true), func(_ context.Context, name string) error {
		if name != app {
			t.Errorf("queued %q, want %q", name, app)
		}
		return nil
	}, metrics.New(prometheus.NewRegistry()), client.InstallationRepositories, webhook.Options{AppBotID: client.AppBotID, IgnoreBots: ignoreBots})
}

func expectDelivery(t *testing.T, h *webhook.Handler, event, body string, want int) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, signedRequest(t.Context(), event, body))
	if w.Code != want {
		t.Errorf("%s status %d, want %d (body %q)", event, w.Code, want, w.Body.String())
	}
}

func TestAppActorFiltering(t *testing.T) {
	t.Parallel()
	const pr = "pull_request"
	for _, ignoreBots := range []bool{false, true} {
		t.Run(fmt.Sprintf("ignore bots %t", ignoreBots), func(t *testing.T) {
			t.Parallel()
			var lookups atomic.Int32
			h := newBotHandler(t, &atomic.Bool{}, &lookups, ignoreBots)
			otherBotStatus := http.StatusAccepted
			if ignoreBots {
				otherBotStatus = http.StatusNoContent
			}
			for _, tc := range []struct {
				name, event, body string
				want              int
			}{
				{"human checks dashboard box", issues, issueEdit(humanActor, appActor), http.StatusAccepted},
				{"another bot checks dashboard box", issues, issueEdit(otherBot, appActor), otherBotStatus},
				{"another bot edits renovate PR", pr, prDelivery("edited", otherBot), otherBotStatus},
				{"another bot closes renovate PR", pr, prDelivery("closed", otherBot), otherBotStatus},
				{"own app edits dashboard", issues, issueEdit(appActor, appActor), http.StatusNoContent},
				{"own app edits renovate PR", pr, prDelivery("edited", appActor), http.StatusNoContent},
				{"own app closes renovate PR", pr, prDelivery("closed", appActor), http.StatusNoContent},
				{"own app ID without actor type is still ignored", pr, prDelivery("edited", `{"id":918,"login":"alice-renamed[bot]"}`), http.StatusNoContent},
				{"human edits issue authored by another bot", issues, issueEdit(humanActor, otherBot), http.StatusNoContent},
				{"another bot pushes to default branch", push, `{"ref":"refs/heads/main","sender":` + otherBot + `,` + installed + `,` + repo + `}`, http.StatusAccepted},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					expectDelivery(t, h, tc.event, tc.body, tc.want)
				})
			}
		})
	}
}

func TestAppIdentityUnavailableThenRecovered(t *testing.T) {
	t.Parallel()
	var offline atomic.Bool
	var lookups atomic.Int32
	offline.Store(true)
	h := newBotHandler(t, &offline, &lookups, false)
	expectDelivery(t, h, push, `{"ref":"refs/heads/main",`+repo+`}`, http.StatusAccepted)
	if lookups.Load() != 0 {
		t.Error("push consulted GitHub for the App identity")
	}
	expectDelivery(t, h, "pull_request", prDelivery("edited", appActor), http.StatusServiceUnavailable)
	offline.Store(false)
	expectDelivery(t, h, issues, issueEdit(otherBot, appActor), http.StatusAccepted)
	offline.Store(true)
	expectDelivery(t, h, "pull_request", prDelivery("edited", appActor), http.StatusNoContent)
	expectDelivery(t, h, issues, issueEdit(otherBot, appActor), http.StatusAccepted)
	if got := lookups.Load(); got != 2 {
		t.Errorf("App slug requested %d times, want one failed lookup and one successful lookup", got)
	}
}
