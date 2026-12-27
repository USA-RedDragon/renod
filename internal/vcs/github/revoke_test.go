package github_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	revokePath  = "/installation/token"
	sampleToken = "example-installation-token"
)

func newRevoker(t *testing.T, endpoint string, client *http.Client) *github.Client {
	t.Helper()
	_, text := newKey(t)
	c, err := github.New(endpoint, 42, text, client)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRevokeToken(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusNoContent, http.StatusUnauthorized, http.StatusOK, http.StatusForbidden, http.StatusTooManyRequests, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodDelete || r.RequestURI != "/api/v3"+revokePath || r.Header.Get("Authorization") != "Bearer "+sampleToken {
					t.Error("unexpected request or authorization")
				}
				w.Header().Set("Location", "/"+sampleToken)
				w.Header().Set("Retry-After", sampleToken)
				w.WriteHeader(code)
				if code != http.StatusNoContent {
					fmt.Fprint(w, sampleToken)
				}
			}))
			t.Cleanup(srv.Close)
			c := newRevoker(t, srv.URL+"/api/v3/", srv.Client())
			err := c.RevokeToken(t.Context(), sampleToken)
			if calls.Load() != 1 {
				t.Errorf("got %d calls, want 1", calls.Load())
			}
			if code == http.StatusNoContent || code == http.StatusUnauthorized {
				if err != nil {
					t.Error(err)
				}
			} else {
				checkSafeStatus(t, err, code)
			}
		})
	}
}

func checkSafeStatus(t *testing.T, err error, code int) {
	t.Helper()
	var status *github.StatusError
	if !errors.As(err, &status) || status.Status != code {
		t.Fatalf("expected status %d", code)
	}
	if strings.Contains(err.Error(), sampleToken) || strings.Contains(status.RetryAfter, sampleToken) {
		t.Error("error exposed the installation token")
	}
}

func TestMetadataCleanup(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	for _, code := range []int{http.StatusOK, http.StatusBadGateway, http.StatusFound} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()
			var pages, deletes atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("POST /app/installations/7/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprintf(w, `{"token":%q}`, sampleToken)
			})
			mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, r *http.Request) {
				pages.Add(1)
				if r.URL.Query().Get("page") == "1" {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
					fmt.Fprint(w, `{"repositories":[{"id":1}]}`)
					return
				}
				if code != http.StatusOK {
					w.Header().Set("Retry-After", sampleToken)
					w.Header().Set("Location", "/"+sampleToken)
					http.Error(w, sampleToken, code)
					return
				}
				fmt.Fprint(w, `{"repositories":[]}`)
			})
			mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
				t.Error("unexpected redirect")
				w.WriteHeader(http.StatusNotFound)
			})
			mux.HandleFunc("DELETE "+revokePath, func(w http.ResponseWriter, r *http.Request) {
				deletes.Add(1)
				if pages.Load() != 2 || r.Header.Get("Authorization") != "Bearer "+sampleToken {
					t.Error("expected metadata token after both pages")
				}
				w.WriteHeader(http.StatusServiceUnavailable)
			})
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			c, err := github.New(srv.URL, 42, text, srv.Client())
			if err != nil {
				t.Fatal(err)
			}
			repos, err := c.InstallationRepositories(t.Context(), 7)
			if len(repos) != 1 || deletes.Load() != 1 {
				t.Errorf("got %d repositories and %d deletes, want one of each", len(repos), deletes.Load())
			}
			if code != http.StatusOK {
				checkSafeStatus(t, err, code)
			} else if err != nil {
				t.Error(err)
			}
		})
	}
}

func TestRevocationRetries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls <= 2 {
				return nil, errors.New(r.Header.Get("Authorization"))
			}
			w := httptest.NewRecorder()
			w.WriteHeader(http.StatusNoContent)
			return w.Result(), nil
		})
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transport})
		if err := c.RevokeToken(t.Context(), sampleToken); err == nil || strings.Contains(err.Error(), sampleToken) {
			t.Fatal("expected a sanitized transport error")
		}
		c.DiscardToken(t.Context(), sampleToken)
		if calls != 2 {
			t.Fatal("expected immediate discard")
		}
		time.Sleep(time.Minute)
		c.RetryRevocations(t.Context())
		time.Sleep(time.Minute)
		c.RetryRevocations(t.Context())
		if calls != 3 {
			t.Errorf("got %d calls, want just one retry", calls)
		}
	})
}

func TestRevocationBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transport})
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		start := time.Now()
		c.DiscardToken(ctx, sampleToken)
		if time.Since(start) != time.Millisecond {
			t.Fatal("ignored caller deadline")
		}
		start = time.Now()
		c.DiscardToken(t.Context(), "another-token")
		if time.Since(start) != 2*time.Second {
			t.Fatal("expected two-second timeout")
		}
		time.Sleep(time.Minute)
		start = time.Now()
		c.RetryRevocations(t.Context())
		if time.Since(start) != 2*time.Second || calls != 3 {
			t.Fatalf("expected a single two-second retry budget; elapsed=%v calls=%d", time.Since(start), calls)
		}
		time.Sleep(time.Hour)
		c.RetryRevocations(t.Context())
		if calls != 3 {
			t.Error("retried expired tokens")
		}
	})
}

func TestTransientRevocationMetrics(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const failuresMetric = "renovate_server_transient_credential_release_failures_total"
		reg := prometheus.NewRegistry()
		status, requests := http.StatusBadGateway, 0
		client := &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			requests++
			w := httptest.NewRecorder()
			if status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "2")
			}
			w.WriteHeader(status)
			return w.Result(), nil
		})}
		_, key := newKey(t)
		c, err := github.NewWithMetrics("https://api.example.com", 42, key, client, metrics.New(reg))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		checkSafeStatus(t, c.RevokeToken(ctx, sampleToken), status)
		requireCounter(t, reg, failuresMetric, nil, 0)
		c.DiscardToken(ctx, sampleToken)
		requireCounter(t, reg, failuresMetric, nil, 1)

		status = http.StatusTooManyRequests
		c.RetryRevocations(ctx)
		requireCounter(t, reg, failuresMetric, nil, 2)
		c.RetryRevocations(ctx)
		requireCounter(t, reg, failuresMetric, nil, 2)
		requireAPIRequests(t, reg, outcomeRateLimit, 1)
		if err := c.Release(ctx, vcs.Credential{Value: "example-run-token"}); !errors.Is(err, vcs.ErrReleaseDeferred) {
			t.Errorf("completed run release during pause: %v, want deferral", err)
		}

		status = http.StatusNoContent
		time.Sleep(2 * time.Second)
		c.RetryRevocations(ctx)
		c.RetryRevocations(ctx)
		requireCounter(t, reg, failuresMetric, nil, 2)
		requireAPIRequests(t, reg, outcomeSuccess, 1)
		requireAPIRequests(t, reg, outcomeServer, 2)

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		c.DiscardToken(cancelCtx, sampleToken)
		c.RetryRevocations(cancelCtx)
		time.Sleep(2 * time.Hour)
		c.RetryRevocations(ctx)
		requireCounter(t, reg, failuresMetric, nil, 2)
		if requests != 4 {
			t.Errorf("transient and external revocations dispatched %d requests, want 4", requests)
		}
	})
}
