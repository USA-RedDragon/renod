package webhook_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestDeliveryContract(t *testing.T) {
	t.Parallel()
	const (
		pr          = "pull_request"
		access      = "installation_repositories"
		created     = `{"action":"created",` + installed + `}`
		defaultPush = `{"ref":"refs/heads/main",` + repo + `}`
		missingID   = "missing installation ID\n"
		unavailable = "GitHub App bot identity unavailable\n"
		canceled    = "delivery canceled before all runs were queued\n"
		ignored     = "ignored"
		failed      = "failed"
		queued      = "queued"
		invalid     = "invalid"
	)
	for _, tc := range []struct {
		name, event, body, fault string
		status                   int
		response, result         string
		attempts                 []string
	}{
		{"invalid signature before parsing", push, "{", "signature", 401, "invalid signature\n", "", nil},
		{"malformed", push, "{", "", 400, "the payload is not JSON\n", invalid, nil},
		{"unknown event malformed", "custom", "{", "", 400, "the payload is not JSON\n", invalid, nil},
		{"ping", "ping", "{}", "", 204, "", ignored, nil},
		{"self push", push, `{"ref":"refs/heads/main",` + repo + `,` + bot + `}`, "", 202, "", queued, []string{app}},
		{"missing default branch", push, `{"ref":"refs/heads/","repository":{"full_name":"example-org/app"}}`, "", 204, "", ignored, nil},
		{"no issue sender", issues, issueEdit(`{}`, appActor), "", 204, "", ignored, nil},
		{"missing author type", issues, issueEdit(humanActor, `{"id":918}`), "", 202, "", queued, []string{app}},
		{"wrong author type", issues, issueEdit(humanActor, `{"id":918,"type":"User"}`), "", 204, "", ignored, nil},
		{"missing author id", issues, issueEdit(humanActor, `{"type":"Bot"}`), "", 204, "", ignored, nil},
		{"dashboard closed", issues, strings.Replace(issueEdit(humanActor, appActor), "edited", "closed", 1), "", 204, "", ignored, nil},
		{"missing resolver", issues, issueEdit(humanActor, appActor), "resolver", 503, unavailable, failed, nil},
		{"invalid bot id", pr, prDelivery("closed", humanActor), "id", 503, unavailable, failed, nil},
		{"lookup failed", pr, prDelivery("edited", humanActor), "lookup", 503, unavailable, failed, nil},
		{"no pr sender", pr, prDelivery("closed", `{}`), "", 204, "", ignored, nil},
		{"pr title", pr, strings.Replace(prDelivery("edited", humanActor), "body", "title", 1), "", 204, "", ignored, nil},
		{"pr opened", pr, prDelivery("opened", humanActor), "", 204, "", ignored, nil},
		{"filtered before lookup", pr, strings.Replace(prDelivery("edited", humanActor), app, "mallory/app", 1), "lookup", 204, "", ignored, nil},
		{"closed by human", pr, prDelivery("closed", humanActor), "", 202, "", queued, []string{app}},
		{"missing installation", installationEvent, `{"action":"created"}`, "", 400, missingID, invalid, nil},
		{"explicit empty list", installationEvent, `{"action":"created",` + installed + `,"repositories":[]}`, "", 204, "", ignored, nil},
		{"suspended", installationEvent, `{"action":"suspend"}`, "", 204, "", ignored, nil},
		{"missing access id", access, `{"action":"added","repositories_added":[{"id":1}]}`, "", 400, missingID, invalid, nil},
		{"empty additions", access, `{"action":"added"}`, "", 204, "", ignored, nil},
		{"removed", access, `{"action":"removed","repositories_added":[{"id":1}]}`, "", 204, "", ignored, nil},
		{"unknown id", access, `{"action":"added",` + installed + `,"repositories_added":[{"id":0},{"id":3}]}`, "", 204, "", ignored, nil},
		{"added by self", access, `{"action":"added",` + installed + `,` + bot + `,"repositories_added":[{"id":1}]}`, "", 202, "", queued, []string{app}},
		{"metadata failed", installationEvent, created, "metadata", 502, "failed to load installation repositories\n", failed, nil},
		{"metadata canceled", installationEvent, created, "cancel", 503, canceled, failed, nil},
		{"partial failure", installationEvent, created, "enqueue", 500, "failed to queue a run\n", failed, []string{app, repoA}},
		{"canceled after enqueue", push, defaultPush, "stop", 503, canceled, failed, []string{app}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m := metrics.New(prometheus.NewRegistry())
			var attempts []string
			options := webhook.Options{AppBotID: func(ctx context.Context, _ int64) (int64, error) {
				if end, ok := ctx.Deadline(); !ok || time.Until(end) > 4*time.Second {
					t.Error("unbounded identity lookup")
				}
				switch tc.fault {
				case "lookup":
					return 0, io.ErrUnexpectedEOF
				case "id":
					return 0, nil
				}
				return appUserID, nil
			}}
			if tc.fault == "resolver" {
				options.AppBotID = nil
			}
			h := webhook.New(secret, filter.New([]string{ownerGlob}, true), func(_ context.Context, name string) error {
				attempts = append(attempts, name)
				if tc.fault == "stop" {
					cancel()
				}
				if tc.fault == "enqueue" && name == app {
					return io.ErrUnexpectedEOF
				}
				return nil
			}, m, func(context.Context, int64) ([]github.Repository, error) {
				switch tc.fault {
				case "metadata":
					return nil, io.ErrUnexpectedEOF
				case "cancel":
					cancel()
					return nil, context.Canceled
				}
				return []github.Repository{{ID: 1, FullName: app}, {ID: 2, FullName: repoA}}, nil
			}, options)
			r := signedRequest(ctx, tc.event, tc.body)
			if tc.fault == "signature" {
				r.Header.Del(signatureHeader)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status || w.Body.String() != tc.response || !slices.Equal(attempts, tc.attempts) {
				t.Errorf("got %d %q attempts %q; want %d %q attempts %q", w.Code, w.Body.String(), attempts, tc.status, tc.response, tc.attempts)
			}
			if tc.result == "" {
				if testutil.CollectAndCount(m.Deliveries) != 0 || testutil.ToFloat64(m.SignatureFailures) != 1 {
					t.Error("wrong signature metrics")
				}
				return
			}
			label := tc.event
			if label == "custom" {
				label = "other"
			}
			if testutil.ToFloat64(m.Deliveries.WithLabelValues(label, tc.result)) != 1 || testutil.CollectAndCount(m.Deliveries) != 1 {
				t.Errorf("expected one %s/%s delivery", label, tc.result)
			}
		})
	}
}

type brokenDeadline struct{ *httptest.ResponseRecorder }

func (*brokenDeadline) SetReadDeadline(time.Time) error { return errors.New("deadline failed") }

func TestBodyFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		response string
	}{
		{"deadline", 503, "cannot set payload read deadline\n"},
		{"timeout", 503, "timed out reading the payload\n"},
		{"read", 400, "cannot read the payload\n"},
		{"limit", 413, "payload too large\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := metrics.New(prometheus.NewRegistry())
			h := webhook.New(secret, filter.New(nil, true), nil, m, nil, webhook.Options{})
			r := signedRequest(t.Context(), push, "{}")
			w := httptest.NewRecorder()
			var writer http.ResponseWriter = w
			switch tc.name {
			case "deadline":
				writer = &brokenDeadline{w}
			case "limit":
				r.ContentLength = -1
				r.Body = io.NopCloser(strings.NewReader(strings.Repeat(" ", 25<<20+1)))
			case "timeout":
				r.Body = io.NopCloser(readFunc(func([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }))
			default:
				r.Body = io.NopCloser(readFunc(func([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }))
			}
			h.ServeHTTP(writer, r)
			if w.Code != tc.status || w.Body.String() != tc.response || testutil.CollectAndCount(m.Deliveries) != 0 || testutil.ToFloat64(m.SignatureFailures) != 0 {
				t.Errorf("got %d %q, want %d %q and no metrics", w.Code, w.Body.String(), tc.status, tc.response)
			}
		})
	}
}
