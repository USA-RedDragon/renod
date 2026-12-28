package gitlab_test

import (
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

const (
	cursorParam = "id_after"
	apiRoot     = "/git/api/v4/"
	projectsAPI = apiRoot + "projects"
	userAPI     = apiRoot + "user"
	workerToken = "example-worker-token"
	tokenHeader = "Private-Token"
	repository  = "example-org/team/library"
)

// Derived from https://docs.gitlab.com/api/projects/#list-all-projects.
const listPageOne = `[
  {"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main","archived":false,"empty_repo":false,"repository_access_level":"enabled","merge_requests_access_level":"enabled"},
  {"id":2,"path_with_namespace":"example-org/team/archived","default_branch":"main","archived":true,"empty_repo":false,"repository_access_level":"enabled","merge_requests_access_level":"enabled"}
]`

const listPageTwo = `[
  {"id":3,"path_with_namespace":"example-org/fork","default_branch":"main","archived":false,"empty_repo":false,"repository_access_level":"enabled","merge_requests_access_level":"enabled","forked_from_project":{"id":1,"path_with_namespace":"example-org/team/library"}},
  {"id":4,"path_with_namespace":"example-org/no-merge-requests","default_branch":"main","archived":false,"empty_repo":false,"repository_access_level":"enabled","merge_requests_access_level":"disabled"}
]`

// Derived from https://docs.gitlab.com/api/projects/#retrieve-a-project.
const projectDetails = `{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main","archived":false,"empty_repo":false,"repository_access_level":"enabled","merge_requests_access_level":"enabled","permissions":{"project_access":null,"group_access":{"access_level":30,"notification_level":3}}}`

func TestRepositoriesFollowKeysetLinkAndKeepFlags(t *testing.T) {
	t.Parallel()
	client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != projectsAPI {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		query := r.URL.Query()
		if query.Get("membership") != "true" || query.Get("min_access_level") != "30" || query.Get("pagination") != "keyset" || query.Get("order_by") != "id" || query.Get("sort") != "asc" {
			t.Errorf("unexpected project query: %v", query)
		}
		if query.Get(cursorParam) == "4" {
			_, _ = fmt.Fprint(w, `[]`)
			return
		}
		page, cursor := listPageOne, "2"
		if query.Get(cursorParam) == "2" {
			page, cursor = listPageTwo, "4"
		}
		// GitLab CE 19.2 sends these extra defaults and a last cursor to an empty page.
		query.Set(cursorParam, cursor)
		query.Set("page", "1")
		for _, key := range []string{"imported", "owned", "simple", "starred", "statistics", "with_custom_attributes", "with_issues_enabled", "with_merge_requests_enabled"} {
			if query.Has(key) {
				t.Errorf("controller copied server pagination default %s into request", key)
			}
			query.Set(key, "false")
		}
		w.Header().Set("Link", fmt.Sprintf(`<https://%s%s?%s>; rel="next"`, r.Host, projectsAPI, query.Encode()))
		_, _ = fmt.Fprint(w, page)
	})
	got, err := client.Repositories(t.Context())
	want := []vcs.Repository{
		{FullName: repository},
		{FullName: "example-org/team/archived", Archived: true},
		{FullName: "example-org/fork", Fork: true},
		{FullName: "example-org/no-merge-requests", Disabled: true},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Repositories() = %+v, %v; want %+v", got, err, want)
	}
}

func TestRepositoriesNeverFollowUnsafeOrRepeatedLinks(t *testing.T) {
	t.Parallel()
	for _, link := range []string{
		`<https://example.com/api/v4/projects?id_after=2>; rel="next"`,
		`</git/api/v4/user?id_after=2>; rel="next"`,
		`<?membership=false&id_after=2>; rel="next"`,
		`<?id_after=2&simple=true>; rel="next"`,
		`<?id_after=2&page=2>; rel="next"`,
		`<?id_after=2&private_token=example-worker-token>; rel="next"`,
		`<?id_after=2>; rel="next", <?id_after=4>; rel="next"`,
		`<?id_after=2>; rel="next"`,
	} {
		t.Run(link, func(t *testing.T) {
			t.Parallel()
			client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Link", link)
				if r.URL.Query().Has(cursorParam) {
					_, _ = fmt.Fprint(w, listPageTwo)
					return
				}
				_, _ = fmt.Fprint(w, listPageOne)
			})
			got, err := client.Repositories(t.Context())
			if err == nil || len(got) < 2 || got[0].FullName != repository || strings.Contains(err.Error(), workerToken) {
				t.Fatalf("Repositories() = %+v, %v; want safe partial result and error", got, err)
			}
		})
	}
}

func TestAcquireChecksCurrentAccessAndDoesNotRevokeSharedToken(t *testing.T) {
	t.Parallel()
	client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != projectsAPI+"/example-org%2Fteam%2Flibrary" {
			t.Errorf("unexpected access-check path: %s", r.URL.EscapedPath())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = fmt.Fprint(w, projectDetails)
	})
	first, err := client.Acquire(t.Context(), repository)
	if err != nil || first != (vcs.Credential{Value: workerToken}) {
		t.Fatal("first acquisition should supply configured credential without a fabricated expiry")
	}
	second, err := client.Acquire(t.Context(), repository)
	if err != nil || second != first {
		t.Fatal("second acquisition should supply the same credential")
	}
	if err := client.Release(t.Context(), first); err != nil {
		t.Fatalf("Release() = %v", err)
	}
	client.Discard(t.Context(), second)
	if third, err := client.Acquire(t.Context(), repository); err != nil || third != second {
		t.Fatal("cleanup must not invalidate the configured credential")
	}
}

func TestAcquireDistinguishesAccessLossAndTemporaryFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		status     int
		response   string
		lostAccess bool
	}{
		{"private or missing", http.StatusNotFound, workerToken, true},
		{"expired credential", http.StatusUnauthorized, workerToken, false},
		{"unqualified forbidden", http.StatusForbidden, workerToken, false},
		{"insufficient role", http.StatusOK, strings.ReplaceAll(projectDetails, `"access_level":30`, `"access_level":20`), true},
		{"project renamed", http.StatusOK, strings.ReplaceAll(projectDetails, repository, "example-org/renamed"), true},
		{"incomplete project", http.StatusOK, `{"id":1}`, false},
		{"throttle", http.StatusTooManyRequests, workerToken, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case userAPI:
					_, _ = fmt.Fprint(w, workerAccount)
				case memberByID:
					_, _ = fmt.Fprint(w, `{"id":51,"state":"active","access_level":20}`)
				default:
					w.WriteHeader(tc.status)
					_, _ = fmt.Fprint(w, tc.response)
				}
			})
			got, err := client.Acquire(t.Context(), repository)
			if got.Value != "" || err == nil || strings.Contains(err.Error(), workerToken) || errors.Is(err, vcs.ErrNotAccessible) != tc.lostAccess {
				t.Fatalf("Acquire() error = %v; want no token and access loss %v", err, tc.lostAccess)
			}
		})
	}
}

// Derived from https://docs.gitlab.com/api/project_members/#retrieve-a-member-of-a-project.
const memberByID = projectsAPI + "/1/members/all/51"
const workerAccount = `{"id":51,"username":"project_1_bot_example","bot":true}`

func TestAcquireChecksEffectiveInvitedGroupMembership(t *testing.T) {
	t.Parallel()
	client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case userAPI:
			_, _ = fmt.Fprint(w, workerAccount)
		case memberByID:
			_, _ = fmt.Fprint(w, `{"id":51,"state":"active","access_level":30}`)
		default:
			_, _ = fmt.Fprint(w, strings.ReplaceAll(projectDetails, `"access_level":30`, `"access_level":20`))
		}
	})
	got, err := client.Acquire(t.Context(), repository)
	if err != nil || got.Value != workerToken {
		t.Fatalf("Acquire() error = %v; want token for an effective Developer", err)
	}
}

func TestRateLimitCoolsDownAcrossOperations(t *testing.T) {
	t.Parallel()
	calls := make(chan struct{}, 2)
	client := apiClient(t, func(w http.ResponseWriter, _ *http.Request) {
		calls <- struct{}{}
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	_, err := client.Repositories(t.Context())
	var unavailable vcs.UnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("Repositories() error = %v; want temporary unavailability", err)
	}
	_, err = client.Acquire(t.Context(), repository)
	if !errors.As(err, &unavailable) || len(calls) != 1 {
		t.Fatalf("Acquire() error = %v after %d requests; want cooldown without a second HTTP request", err, len(calls))
	}
}

func TestRateLimitCooldownExpiresAtBound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, retry, reset string
		want               time.Duration
	}{
		{"huge Retry-After seconds", "9223372036854775807", "", 5 * time.Minute},
		{"far Retry-After date", "Fri, 01 Jan 2100 00:00:00 GMT", "", 5 * time.Minute},
		{"far RateLimit-Reset", "", "4102444800", 5 * time.Minute},
		{"invalid hints", "invalid", "invalid", 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			client := apiClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Connection", "close")
				if calls.Add(1) == 1 {
					w.Header().Set("Retry-After", tc.retry)
					w.Header().Set("RateLimit-Reset", tc.reset)
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				_, _ = fmt.Fprint(w, listPageOne)
			})
			synctest.Test(t, func(t *testing.T) {
				var unavailable vcs.UnavailableError
				if _, err := client.Repositories(t.Context()); !errors.As(err, &unavailable) {
					t.Fatalf("first request error = %v; want upstream throttle", err)
				}
				time.Sleep(tc.want - time.Nanosecond)
				if _, err := client.Repositories(t.Context()); !errors.As(err, &unavailable) || calls.Load() != 1 {
					t.Fatalf("before expiry: error = %v, HTTP calls = %d; want local cooldown", err, calls.Load())
				}
				time.Sleep(time.Nanosecond)
				if repos, err := client.Repositories(t.Context()); err != nil || len(repos) != 2 || calls.Load() != 2 {
					t.Fatalf("at %v: repositories = %v, error = %v, HTTP calls = %d; want resumed discovery", tc.want, repos, err, calls.Load())
				}
			})
		})
	}
}

func TestClientRejectsRedirectsAndUntrustedCA(t *testing.T) {
	t.Parallel()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != userAPI {
			t.Errorf("request followed unsafe redirect: %s", r.URL.Path)
		}
		w.Header().Set("Location", projectsAPI)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	options := gitlab.Options{Endpoint: server.URL + apiRoot, Token: workerToken}
	client, err := gitlab.New(options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Principal(t.Context()); err == nil {
		t.Fatal("untrusted CA should fail")
	}
	options.CAFile = serverCA(t, server)
	client, err = gitlab.New(options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Principal(t.Context()); err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("Principal() error = %v; want redirect rejected", err)
	}
}

func TestClientValidatesEndpointAndCA(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{
		"http://example.com/api/v4/",
		"https://example.com/api/v4/?token=" + workerToken,
		"https://" + workerToken + "@example.com/api/v4/",
		"https://example.com/git/%2f/api/v4/",
		"https://example.com/git/../api/v4/",
		"https://example.com/api/v4/#",
	} {
		t.Run(endpoint, func(t *testing.T) {
			t.Parallel()
			if _, err := gitlab.New(gitlab.Options{Endpoint: endpoint, Token: workerToken}); err == nil || strings.Contains(err.Error(), workerToken) {
				t.Fatalf("New() error = %v; want redacted invalid-endpoint error", err)
			}
		})
	}
	ca := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(ca, []byte(workerToken), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := gitlab.New(gitlab.Options{Endpoint: "https://example.com/api/v4/", Token: workerToken, CAFile: ca}); err == nil || strings.Contains(err.Error(), workerToken) {
		t.Fatalf("New() error = %v; want redacted invalid-CA error", err)
	}
}

func TestPrincipalDifferentiatesRejectedWorkerTokenFromThrottle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		quota    bool
		badToken bool
	}{
		{"unauthorized", http.StatusUnauthorized, false, true},
		{"forbidden", http.StatusForbidden, false, true},
		{"quota forbidden", http.StatusForbidden, true, false},
		{"rate limited", http.StatusTooManyRequests, false, false},
		{"upstream error", http.StatusBadGateway, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := apiClient(t, func(w http.ResponseWriter, _ *http.Request) {
				if tc.quota {
					w.Header().Set("Retry-After", "120")
				}
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, workerToken)
			})
			id, err := client.Principal(t.Context())
			if id != 0 || err == nil || errors.Is(err, gitlab.ErrWorkerAuth) != tc.badToken || strings.Contains(err.Error(), workerToken) {
				t.Fatalf("Principal() = %d, %v; want permanent auth error %v and no leaked token", id, err, tc.badToken)
			}
			if tc.badToken && !strings.Contains(err.Error(), "gitlab.token") {
				t.Fatalf("Principal() auth error = %v; want the setting name", err)
			}
		})
	}
}

func TestPrincipalCachesSuccessfulUserLookup(t *testing.T) {
	t.Parallel()
	calls := make(chan struct{}, 2)
	client := apiClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls <- struct{}{}
		if r.URL.Path != userAPI {
			t.Errorf("unexpected principal path: %s", r.URL.Path)
		}
		_, _ = fmt.Fprint(w, workerAccount)
	})
	for range 2 {
		if id, err := client.Principal(t.Context()); err != nil || id != 51 {
			t.Fatalf("Principal() = %d, %v; want 51", id, err)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("principal calls = %d; want one", len(calls))
	}
}

func TestValidRepositoryAcceptsGitLabNamespaces(t *testing.T) {
	t.Parallel()
	for _, name := range []string{repository, "example-org/library", "Example-Org/team/library-1.2", "example-org/_team/library"} {
		if !gitlab.ValidRepository(name) {
			t.Errorf("rejected project path %q", name)
		}
	}
	for _, name := range []string{"library", "example-org//library", "example-org/../library", "example-org/library ", "example-org/library,other", "https://example.com/library", "example-org/library%2Fother", "example-org/library.git", "example-org/library\n"} {
		if gitlab.ValidRepository(name) {
			t.Errorf("accepted invalid project path %q", name)
		}
	}
}

func apiClient(t *testing.T, serve http.HandlerFunc) *gitlab.Client {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get(tokenHeader) != workerToken {
			t.Error("unexpected API method or worker authentication")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		serve(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := gitlab.New(gitlab.Options{Endpoint: server.URL + apiRoot, Token: workerToken, CAFile: serverCA(t, server)})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func serverCA(t *testing.T, server *httptest.Server) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "ca.pem")
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(name, cert, 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}
