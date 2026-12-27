package cmd_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const (
	releaseRecordName = "renovate-server-revocations"
	tokenMetricsNS    = "example-org"
)

func TestIdleRevocationMetricsRequests(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		exists bool
	}{{name: "absent"}, {name: "empty", exists: true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kube := fake.NewClientset()
			store := kubernetes.New(nil, nil, kube.CoreV1().Secrets(tokenMetricsNS), nil, nil, nil)
			if tc.exists {
				item := vcs.Credential{Value: "example-idle-token", ExpiresBy: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}
				if err := store.UpdateReleases(t.Context(), []vcs.Credential{item}, nil); err != nil {
					t.Fatal(err)
				}
				if err := store.UpdateReleases(t.Context(), nil, []vcs.Credential{item}); err != nil {
					t.Fatal(err)
				}
			}
			kube.ClearActions()
			reg := prometheus.NewRegistry()
			client := metricsRevoker(t, reg, func(*http.Request) (*http.Response, error) {
				t.Error("idle retry made an HTTP request to GitHub")
				return nil, context.Canceled
			})
			client.SetReleaseStore(store)
			synctest.Test(t, func(t *testing.T) {
				term, stop := context.WithCancel(t.Context())
				defer stop()
				go client.RunRevocations(term)
				synctest.Wait()
				for range 3 {
					if _, err := reg.Gather(); err != nil {
						t.Fatal(err)
					}
				}
				if actions := kube.Actions(); len(actions) != 1 {
					t.Errorf("idle pass and scrapes made %d Kubernetes requests, want 1", len(actions))
				} else if a, ok := actions[0].(clienttesting.GetAction); !ok || a.GetResource().Resource != "secrets" || a.GetName() != releaseRecordName {
					t.Errorf("idle request = %v, want GET revocation Secret", actions[0])
				}
			})
		})
	}
}

type releaseMetricsTransport func(*http.Request) (*http.Response, error)

func (f releaseMetricsTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func metricsRevoker(t *testing.T, reg *prometheus.Registry, transport releaseMetricsTransport) *github.Client {
	t.Helper()
	client, err := github.NewWithMetrics("https://api.example.com", 42, fixtureKey(t), &http.Client{Transport: transport}, metrics.New(reg))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestPendingRevocationMetricsOnHandover(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		kube := fake.NewClientset()
		store := kubernetes.New(nil, nil, kube.CoreV1().Secrets(tokenMetricsNS), nil, nil, nil)
		expires := time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)
		duplicate := vcs.Credential{Value: "example-duplicate", ExpiresBy: expires}
		shared := vcs.Credential{Value: "example-shared", ExpiresBy: expires}
		local := vcs.Credential{Value: "example-local", ExpiresBy: expires}
		if err := store.UpdateReleases(t.Context(), []vcs.Credential{duplicate, shared}, nil); err != nil {
			t.Fatal(err)
		}
		var outage atomic.Bool
		outage.Store(true)
		kube.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
			if outage.Load() {
				return true, nil, errors.New("store unavailable")
			}
			return false, nil, nil
		})
		revoke := func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if outage.Load() {
				w.Header().Set("Retry-After", "30")
				w.WriteHeader(http.StatusTooManyRequests)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
			return w.Result(), nil
		}
		oldReg, newReg := prometheus.NewRegistry(), prometheus.NewRegistry()
		old, next := metricsRevoker(t, oldReg, revoke), metricsRevoker(t, newReg, revoke)
		old.SetReleaseStore(store)
		next.SetReleaseStore(store)
		duplicate.ExpiresBy = time.Now().Add(59 * time.Minute).UTC().Format(time.RFC3339Nano)
		old.Discard(t.Context(), duplicate)
		old.Discard(t.Context(), local)
		checkPendingRevocations(t, oldReg, 0)
		checkPendingRevocations(t, newReg, 0)

		term, stop := context.WithCancel(t.Context())
		defer stop()
		go old.RunRevocations(term)
		synctest.Wait()
		checkPendingRevocations(t, oldReg, 3)
		checkPendingRevocations(t, newReg, 0)

		stop()
		synctest.Wait()
		checkPendingRevocations(t, oldReg, 0)
		term, stopNext := context.WithCancel(t.Context())
		defer stopNext()
		go next.RunRevocations(term)
		synctest.Wait()
		checkPendingRevocations(t, newReg, 2)
		outage.Store(false)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		checkPendingRevocations(t, newReg, 0)
	})
}

func checkPendingRevocations(t *testing.T, reg *prometheus.Registry, want float64) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "renovate_server_transient_credential_releases_pending" {
			if got := family.GetMetric()[0].GetGauge().GetValue(); got != want {
				t.Errorf("pending transient token releases = %v, want %v", got, want)
			}
			return
		}
	}
	t.Error("missing pending transient token releases gauge")
}
