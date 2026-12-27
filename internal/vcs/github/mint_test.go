package github_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestMintResponseTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		posted := false
		transport := transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodPost {
				t.Error("unexpected request")
			}
			posted = true
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transport})
		start := time.Now()
		_, err := c.InstallationRepositories(t.Context(), 42)
		c.Drain(t.Context())
		if !posted || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 10*time.Second {
			t.Fatal("expected a bounded mint even without cancellation")
		}
	})
}

func TestCancelDuringMint(t *testing.T) {
	t.Parallel()
	for _, listing := range []bool{false, true} {
		t.Run(fmt.Sprintf("listing=%t", listing), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				started, release := make(chan struct{}), make(chan struct{})
				revoked := 0
				transport := transportFunc(func(r *http.Request) (*http.Response, error) {
					w := httptest.NewRecorder()
					switch r.Method {
					case http.MethodGet:
						fmt.Fprint(w, `{"id":42}`)
					case http.MethodPost:
						select {
						case <-started:
							t.Error("unexpected second POST")
							return nil, context.Canceled
						default:
							close(started)
						}
						select {
						case <-r.Context().Done():
							return nil, r.Context().Err()
						case <-release:
						}
						fmt.Fprintf(w, `{"token":%q}`, sampleToken)
					case http.MethodDelete:
						if r.Header.Get("Authorization") != "Bearer "+sampleToken || r.Context().Err() != nil {
							t.Error("invalid late cleanup")
						}
						revoked++
						w.WriteHeader(http.StatusNoContent)
					}
					return w.Result(), nil
				})
				c := newRevoker(t, "https://api.example.com", &http.Client{Transport: transport})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				result := make(chan error, 1)
				go func() {
					if listing {
						_, err := c.InstallationRepositories(ctx, 42)
						result <- err
						return
					}
					_, err := c.Acquire(ctx, "example-org/app")
					result <- err
				}()
				<-started
				cancel()
				select {
				case err := <-result:
					if !errors.Is(err, context.Canceled) {
						t.Errorf("got %v", err)
					}
				case <-time.After(time.Millisecond):
					t.Error("cancellation waited for GitHub")
				}
				drained := make(chan struct{})
				go func() { c.Drain(t.Context()); close(drained) }()
				synctest.Wait()
				select {
				case <-drained:
					t.Error("drain returned during POST")
				default:
				}
				close(release)
				<-drained
				if _, err := c.InstallationRepositories(t.Context(), 42); !errors.Is(err, context.Canceled) {
					t.Error("mint accepted after drain")
				}
				if revoked != 1 {
					t.Errorf("revocations = %d, want one", revoked)
				}
			})
		})
	}
}
