package webhook_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	applied   = "example-org/applied"
	archived  = "example-org/archived"
	forked    = "example-org/forked"
	disabled  = "example-org/disabled"
	renamed   = "example-org/renamed"
	moved     = "example-org/moved"
	removed   = "example-org/removed"
	installed = `"installation":{"id":23}`
	stubs     = `[{"id":1,"full_name":"` + applied + `"},{"id":2,"full_name":"` + archived + `"},` +
		`{"id":3,"full_name":"` + forked + `"},{"id":4,"full_name":"` + disabled + `"},` +
		`{"id":5,"full_name":"` + renamed + `"},{"id":6,"full_name":"` + moved + `"},` +
		`{"id":7,"full_name":"` + removed + `"}]`
)

func TestInstallationWithoutOptionalRepositoryList(t *testing.T) {
	t.Parallel()
	const body = `{"action":"created","sender":` + otherBot + `,` + installed + `}`
	var queued []string
	h := webhook.New(secret, filter.New([]string{ownerGlob}, false), func(_ context.Context, name string) error {
		queued = append(queued, name)
		return nil
	}, metrics.New(prometheus.NewRegistry()), func(context.Context, int64) ([]github.Repository, error) {
		return []github.Repository{{ID: 1, FullName: applied}, {ID: 2, FullName: forked, Fork: true}}, nil
	}, webhook.Options{IgnoreBots: true})
	r := signedRequest(t.Context(), installationEvent, body)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusAccepted || !slices.Equal(queued, []string{applied}) {
		t.Errorf("status %d and queued %q; want %d and %s", w.Code, queued, http.StatusAccepted, applied)
	}
}

func TestInstallationMetadataError(t *testing.T) {
	t.Parallel()
	const body = `{"action":"added",` + installed + `,"repositories_added":` + stubs + `}`
	queued := 0
	h := webhook.New(secret, filter.New([]string{ownerGlob}, false), func(_ context.Context, _ string) error {
		queued++
		return nil
	}, metrics.New(prometheus.NewRegistry()), func(context.Context, int64) ([]github.Repository, error) {
		return []github.Repository{{ID: 1, FullName: applied}}, errors.New("metadata unavailable")
	}, webhook.Options{IgnoreBots: true})
	r := signedRequest(t.Context(), "installation_repositories", body)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadGateway || queued != 0 {
		t.Errorf("metadata lookup failure: status %d and %d enqueues, want %d and none", w.Code, queued, http.StatusBadGateway)
	}
}

func TestInstallationFiltersCurrentRepositoryMetadata(t *testing.T) {
	t.Parallel()
	const addedName = "example-org/updated"
	for _, tc := range []struct {
		event string
		body  string
	}{
		{installationEvent, `{"action":"created","sender":` + otherBot + `,` + installed + `,"repositories":` + stubs + `}`},
		{"installation_repositories", `{"action":"added","sender":` + otherBot + `,` + installed + `,"repositories_added":` + stubs + `}`},
	} {
		t.Run(tc.event, func(t *testing.T) {
			t.Parallel()
			var queued []string
			h := webhook.New(secret, filter.New([]string{ownerGlob}, false), func(_ context.Context, name string) error {
				queued = append(queued, name)
				return nil
			}, metrics.New(prometheus.NewRegistry()), func(_ context.Context, id int64) ([]github.Repository, error) {
				if id != 23 {
					t.Errorf("installation ID %d, want 23", id)
				}
				return []github.Repository{
					{ID: 1, FullName: applied}, {ID: 2, FullName: archived, Archived: true},
					{ID: 3, FullName: forked, Fork: true}, {ID: 4, FullName: disabled, Disabled: true},
					{ID: 5, FullName: addedName}, {ID: 6, FullName: "mallory/moved"},
					{ID: 8, FullName: "example-org/unrelated"},
				}, nil
			}, webhook.Options{IgnoreBots: true})
			r := signedRequest(t.Context(), tc.event, tc.body)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusAccepted {
				t.Errorf("status %d, want %d", w.Code, http.StatusAccepted)
			}
			if want := []string{applied, addedName}; !slices.Equal(queued, want) {
				t.Errorf("queued %q, want only current allowed repositories %q", queued, want)
			}
		})
	}
}
