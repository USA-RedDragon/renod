package gitlab_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

const (
	graphPath        = "/git/api/graphql"
	graphNormal      = `{"data":{"p0":{"fullPath":"example-org/team/library","isForked":false}}}`
	graphHiddenFork  = `{"data":{"p0":{"fullPath":"example-org/team/library","isForked":true}}}`
	graphNoForkField = `{"errors":[{"message":"example-worker-token","extensions":{"code":"undefinedField","typeName":"Project","fieldName":"isForked"}}]}`
)

func TestStrictForkDetectionBatchesProjectsWhoseUpstreamsAreNotVisible(t *testing.T) {
	t.Parallel()
	var graphCalls atomic.Int32
	client := strictForkClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == projectsAPI {
			_, _ = fmt.Fprint(w, replace(listPageOne, `"archived":true`, `"archived":false`))
			return
		}
		graphCalls.Add(1)
		query := graphQuery(t, r)
		if !strings.Contains(query.Query, `p0: project(fullPath: $n0)`) || !strings.Contains(query.Query, `p1: project(fullPath: $n1)`) || query.Variables["n0"] != repository || query.Variables["n1"] != "example-org/team/archived" {
			t.Error("expected both project paths in the same query as variables")
		}
		_, _ = fmt.Fprint(w, `{"data":{"p0":{"fullPath":"example-org/team/library","isForked":false},"p1":{"fullPath":"example-org/team/archived","isForked":true}}}`)
	})
	got, err := client.Repositories(t.Context())
	if err != nil || len(got) != 2 || got[0].Fork || !got[1].Fork || graphCalls.Load() != 1 {
		t.Fatalf("Repositories() = %v, %v, GraphQL calls %d; want one ordinary and one hidden fork", got, err, graphCalls.Load())
	}
}

func TestStrictForkDetectionFailsClosedOnMissingOrPartialData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		response string
		old      bool
	}{
		{graphNoForkField, true},
		{graphNormal, false},
		{`{"data":{"p0":null,"p1":null}}`, false},
		{`{"data":{"p0":{"fullPath":"example-org/other","isForked":false},"p1":{"fullPath":"example-org/team/archived","isForked":false}}}`, false},
		{`{"data":{"p0":{"fullPath":"example-org/team/library","isForked":false}},"errors":[{"message":"example-worker-token"}]}`, false},
	} {
		t.Run(tc.response, func(t *testing.T) {
			t.Parallel()
			client := strictForkClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == projectsAPI {
					_, _ = fmt.Fprint(w, replace(listPageOne, `"archived":true`, `"archived":false`))
					return
				}
				_ = graphQuery(t, r)
				_, _ = fmt.Fprint(w, tc.response)
			})
			got, err := client.Repositories(t.Context())
			if len(got) != 0 || err == nil || strings.Contains(err.Error(), workerToken) {
				t.Fatalf("Repositories() = %v, %v; want safe error and no unclassified projects", got, err)
			}
			if tc.old && (!strings.Contains(err.Error(), "19.2") || !strings.Contains(err.Error(), "forks=true")) {
				t.Fatalf("Repositories() error = %v; want version and remedy", err)
			}
		})
	}
}

func TestStrictForkDetectionBlocksManualCredentialsAndWebhooks(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, response string
		want           bool
	}{
		{"normal project", graphNormal, true},
		{"hidden fork", graphHiddenFork, false},
		{"cannot classify", graphNoForkField, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := strictForkClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == graphPath {
					_ = graphQuery(t, r)
					_, _ = fmt.Fprint(w, tc.response)
					return
				}
				_, _ = fmt.Fprint(w, projectDetails)
			})
			credential, err := client.Acquire(t.Context(), repository)
			if (err == nil) != tc.want || (credential.Value != "") != tc.want || errors.Is(err, vcs.ErrNotAccessible) != (tc.response == graphHiddenFork) {
				t.Fatalf("Acquire() supplied credential %v, error %v; want credential %v", credential.Value != "", err, tc.want)
			}
			hook := signedWebhook(t, client)
			delivery, ok := hook.Preflight(sign(pushHook, pushPayload, time.Now()))
			if !ok {
				t.Fatal("authentic header rejected")
			}
			if _, err := delivery.Decode([]byte(pushPayload)); err != nil {
				t.Fatal(err)
			}
			got, err := delivery.Repositories(t.Context())
			if (len(got) == 1) != tc.want || (err != nil) != (tc.response == graphNoForkField) {
				t.Fatalf("webhook Repositories() = %v, %v; want project %v and unknown-fork error on unsupported server", got, err, tc.want)
			}
		})
	}
}

func strictForkClient(t *testing.T, handler http.HandlerFunc) *gitlab.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	client, err := gitlab.New(gitlab.Options{Endpoint: server.URL + apiRoot, Token: workerToken, CAFile: serverCA(t, server), ExcludeForks: true})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

type graphArguments struct {
	Query     string            `json:"query"`
	Variables map[string]string `json:"variables"`
}

func graphQuery(t *testing.T, r *http.Request) graphArguments {
	t.Helper()
	if r.Method != http.MethodPost || r.URL.Path != graphPath || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+workerToken || r.Header.Get("Content-Type") != "application/json" {
		t.Error("unexpected GraphQL endpoint, method or authentication")
	}
	var body graphArguments
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("malformed GraphQL HTTP payload: %v", err)
	}
	if !strings.Contains(body.Query, "isForked") {
		t.Error("GraphQL query did not request authoritative fork status")
	}
	return body
}
