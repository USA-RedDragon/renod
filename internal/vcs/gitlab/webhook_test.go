package gitlab_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

const (
	legacyToken     = "example-webhook-secret"
	signingBytes    = "01234567890123456789012345678901"
	messageID       = "f5e5f430-f57b-4e6e-9fac-d9128cd7232f"
	legacyHeader    = "X-Gitlab-Token"
	eventHeader     = "X-Gitlab-Event"
	idHeader        = "Webhook-Id"
	timestampHeader = "Webhook-Timestamp"
	signatureHeader = "Webhook-Signature"
	pushHook        = "Push Hook"
	issueHook       = "Issue Hook"
	mrHook          = "Merge Request Hook"
	projectByID     = projectsAPI + "/1"
	otherActor      = `"user":{"id":2}`
	selfActor       = `"user":{"id":51}`
	descriptionDiff = `"description":{"previous":"old","current":"new"}`
	featureRef      = `"ref":"refs/heads/feature"`
	mainRef         = `"ref":"refs/heads/main"`
)

// Adapted from https://docs.gitlab.com/user/project/integrations/webhook_events/#push-events.
const pushPayload = `{
  "object_kind":"push","event_name":"push","project_id":1,
  "after":"da1560886d4f094c3e6c9ef40349f7d38b5d27d7",
  "checkout_sha":"da1560886d4f094c3e6c9ef40349f7d38b5d27d7",
  "ref":"refs/heads/main","user_id":51,
  "project":{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main"}
}`

// Issue shape from https://docs.gitlab.com/user/project/integrations/webhook_events/#issue-events;
// the example action and changes are adapted to a Renovate checkbox edit.
const issuePayload = `{
  "object_kind":"issue","event_type":"issue","user":{"id":2},
  "project":{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main"},
  "object_attributes":{"author_id":51,"project_id":1,"iid":23,"action":"update","type":"Issue","title":"Dependency Dashboard"},
  "changes":{"description":{"previous":"old","current":"new"}}
}`

// Merge request shape and description delta from
// https://docs.gitlab.com/user/project/integrations/webhook_events/#merge-request-events.
const mrPayload = `{
  "object_kind":"merge_request","event_type":"merge_request","user":{"id":2},
  "project":{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main"},
  "object_attributes":{"author_id":51,"target_project_id":1,"source_project_id":2,"source_branch":"renovate/example","iid":24,"action":"update"},
  "changes":{"description":{"previous":"old","current":"new"}}
}`

func TestWebhookDocumentedEvents(t *testing.T) {
	t.Parallel()
	client := apiClient(t, serveHookAPI)
	hook := signedWebhook(t, client)
	for _, tc := range []struct {
		name, event, payload string
		want                 bool
	}{
		{"default push from worker", pushHook, pushPayload, true},
		{"default push missing branch metadata", pushHook, replace(pushPayload, `,"default_branch":"main"`, ""), true},
		{"feature push", pushHook, replace(pushPayload, mainRef, featureRef), false},
		{"branch deletion", pushHook, replace(pushPayload, `"checkout_sha":"da1560886d4f094c3e6c9ef40349f7d38b5d27d7"`, `"checkout_sha":null`), false},
		{"issue body edit", issueHook, issuePayload, true},
		{"bot authored native incident", issueHook, replace(issuePayload, `"type":"Issue"`, `"type":"Incident"`), false},
		{"issue body edit without type", issueHook, replace(issuePayload, `"type":"Issue",`, ""), true},
		{"issue edit by other bot", issueHook, replace(issuePayload, otherActor, `"user":{"id":4,"bot":true}`), true},
		{"issue self edit", issueHook, replace(issuePayload, otherActor, selfActor), false},
		{"issue not authored by worker", issueHook, replace(issuePayload, `"author_id":51`, `"author_id":52`), false},
		{"issue change missing actor", issueHook, replace(issuePayload, otherActor, `"user":null`), false},
		{"issue label-only update", issueHook, replace(issuePayload, descriptionDiff, `"labels":{"previous":[],"current":[1]}`), false},
		{"unrelated work item", issueHook, `{"object_kind":"work_item","event_type":"work_item","object_attributes":{"type":"Task","action":"update"}}`, false},
		{"confidential unrelated work item", "Confidential Issue Hook", `{"object_kind":"work_item","event_type":"confidential_work_item","object_attributes":{"type":"Incident","action":"update"}}`, false},
		{"rename dashboard does not matter", issueHook, replace(issuePayload, "Dependency Dashboard", "Example Dashboard"), true},
		{"confidential issue body", "Confidential Issue Hook", replace(issuePayload, `"event_type":"issue"`, `"event_type":"confidential_issue"`), true},
		{"MR description edit", mrHook, mrPayload, true},
		{"MR title-only update", mrHook, replace(mrPayload, descriptionDiff, `"title":{"previous":"old","current":"new"}`), false},
		{"MR incomplete description change", mrHook, replace(mrPayload, descriptionDiff, `"description":{"current":"new"}`), false},
		{"MR same description", mrHook, replace(mrPayload, descriptionDiff, `"description":{"previous":"old","current":"old"}`), false},
		{"MR closed", mrHook, replace(mrPayload, `"action":"update"`, `"action":"close"`), true},
		{"MR merged", mrHook, replace(mrPayload, `"action":"update"`, `"action":"merge"`), true},
		{"MR closed by self", mrHook, replace(replace(mrPayload, otherActor, selfActor), `"action":"update"`, `"action":"close"`), false},
		{"MR source commit only", mrHook, replace(mrPayload, descriptionDiff, `"updated_at":{"previous":"old","current":"new"}`), false},
		{"MR reopen", mrHook, replace(mrPayload, `"action":"update"`, `"action":"reopen"`), false},
		{"MR unrelated branch", mrHook, replace(mrPayload, "renovate/example", "feature/example"), false},
		{"MR author is not the editor", mrHook, replace(mrPayload, `"author_id":51`, `"author_id":52`), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			headers := sign(tc.event, tc.payload, time.Now())
			delivery, ok := hook.Preflight(headers)
			if !ok {
				t.Fatal("authentic header rejected")
			}
			if _, err := delivery.Decode([]byte(tc.payload)); err != nil {
				t.Fatalf("Decode() = %v", err)
			}
			got, err := delivery.Repositories(t.Context())
			if err != nil || (tc.want && (len(got) != 1 || got[0] != repository)) || (!tc.want && len(got) != 0) {
				t.Fatalf("Repositories() = %v, %v; want repository %v", got, err, tc.want)
			}
		})
	}
}

func TestWebhookSignedModeDoesNotDowngrade(t *testing.T) {
	t.Parallel()
	hook := signedWebhook(t, apiClient(t, noAPI(t)))
	if _, ok := hook.Preflight(http.Header{legacyHeader: {legacyToken}, eventHeader: {pushHook}}); ok {
		t.Fatal("accepted legacy-only request in signing mode")
	}
	for _, tc := range []struct {
		name string
		edit func(http.Header)
	}{
		{"missing signature", func(h http.Header) { h.Del(signatureHeader) }},
		{"malformed signature", func(h http.Header) { h.Set(signatureHeader, "v1,invalid") }},
		{"duplicate signature header", func(h http.Header) { h.Add(signatureHeader, h.Get(signatureHeader)) }},
		{"duplicate message ID", func(h http.Header) { h.Add(idHeader, messageID) }},
		{"duplicate timestamp", func(h http.Header) { h.Add(timestampHeader, h.Get(timestampHeader)) }},
		{"malformed timestamp", func(h http.Header) { h.Set(timestampHeader, "1.2") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			headers := sign(pushHook, pushPayload, time.Now())
			headers.Set(legacyHeader, legacyToken)
			tc.edit(headers)
			if _, ok := hook.Preflight(headers); ok {
				t.Fatal("malformed authentication was accepted")
			}
		})
	}
}

func TestWebhookVerifiesRawBytesAndBoundedFreshness(t *testing.T) {
	t.Parallel()
	hook := signedWebhook(t, apiClient(t, noAPI(t)))
	now := time.Now()
	for _, offset := range []time.Duration{-6 * time.Minute, 6 * time.Minute} {
		if _, ok := hook.Preflight(sign(pushHook, pushPayload, now.Add(offset))); ok {
			t.Fatalf("accepted webhook %v outside the timestamp window", offset)
		}
	}
	headers := sign(pushHook, pushPayload, now)
	headers.Set(legacyHeader, legacyToken)
	delivery, ok := hook.Preflight(headers)
	if !ok {
		t.Fatal("authentic header rejected")
	}
	if event, err := delivery.Decode([]byte(pushPayload + "\n")); !errors.Is(err, vcs.ErrSignature) || event != "" {
		t.Fatalf("altered body: event %q error %v; want no event and invalid signature", event, err)
	}
	bad := sign(pushHook, pushPayload+"\n", now).Get(signatureHeader)
	headers.Set(signatureHeader, bad+" "+headers.Get(signatureHeader))
	delivery, ok = hook.Preflight(headers)
	if !ok {
		t.Fatal("valid list of signature alternatives rejected")
	}
	if event, err := delivery.Decode([]byte(pushPayload)); event != "push" || err != nil {
		t.Fatalf("valid alternate signature: event %q error %v", event, err)
	}
}

func TestWebhookRejectsEventAndTargetMismatches(t *testing.T) {
	t.Parallel()
	hook := signedWebhook(t, apiClient(t, noAPI(t)))
	for _, tc := range []struct{ name, event, payload string }{
		{"wrong event header", issueHook, pushPayload},
		{"mismatched target identity", mrHook, replace(mrPayload, `"target_project_id":1`, `"target_project_id":2`)},
		{"unsafe repository name", pushHook, replace(pushPayload, repository, "example-org/../library")},
		{"missing project identity", issueHook, replace(issuePayload, `"project":{"id":1`, `"project":{"id":0`)},
		{"malformed authenticated JSON", pushHook, `{"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			delivery, ok := hook.Preflight(sign(tc.event, tc.payload, time.Now()))
			if !ok {
				t.Fatal("authentic header rejected")
			}
			_, err := delivery.Decode([]byte(tc.payload))
			var invalid vcs.InvalidError
			if !errors.As(err, &invalid) {
				t.Fatalf("Decode() error = %v; want malformed delivery", err)
			}
		})
	}
}

func TestWebhookLegacyModeChecksExactlyOneConfiguredHeader(t *testing.T) {
	t.Parallel()
	client := apiClient(t, serveHookAPI)
	hook, err := gitlab.NewWebhook(client, gitlab.WebhookOptions{Mode: gitlab.WebhookToken, Secret: legacyToken, Match: allowProject})
	if err != nil {
		t.Fatal(err)
	}
	for _, values := range [][]string{nil, {legacyToken, legacyToken}, {"wrong"}, {legacyToken + "," + legacyToken}} {
		h := make(http.Header)
		for _, value := range values {
			h.Add(legacyHeader, value)
		}
		if _, ok := hook.Preflight(h); ok {
			t.Fatal("accepted a missing, wrong, or duplicate secret header")
		}
	}
	headers := sign(pushHook, pushPayload, time.Now())
	headers.Set(legacyHeader, legacyToken)
	if _, ok := hook.Preflight(headers); ok {
		t.Fatal("legacy decoder ignored a delivered signature")
	}
	headers = make(http.Header)
	headers.Set(legacyHeader, legacyToken)
	headers.Set(eventHeader, pushHook)
	delivery, ok := hook.Preflight(headers)
	if !ok {
		t.Fatal("legacy secret was rejected")
	}
	if _, err := delivery.Decode([]byte(pushPayload)); err != nil {
		t.Fatal(err)
	}
	if got, err := delivery.Repositories(t.Context()); err != nil || len(got) != 1 || got[0] != repository {
		t.Fatalf("legacy Repositories() = %v, %v", got, err)
	}
}

func TestWebhookConfigurationDoesNotGuessMode(t *testing.T) {
	t.Parallel()
	client := apiClient(t, noAPI(t))
	for _, opts := range []gitlab.WebhookOptions{
		{Secret: legacyToken, Match: allowProject},
		{Mode: gitlab.WebhookSigning, Secret: legacyToken, Match: allowProject},
		{Mode: gitlab.WebhookSigning, Secret: "whsec_" + base64.StdEncoding.EncodeToString([]byte("short")), Match: allowProject},
		{Mode: gitlab.WebhookToken, Match: allowProject},
		{Mode: gitlab.WebhookToken, Secret: legacyToken},
	} {
		if _, err := gitlab.NewWebhook(client, opts); err == nil || (opts.Secret != "" && strings.Contains(err.Error(), opts.Secret)) {
			t.Fatal("expected redacted webhook configuration error")
		}
	}
}

func TestWebhookDoesNotUsePayloadSuppliedURLOrBypassFilter(t *testing.T) {
	t.Parallel()
	client := apiClient(t, noAPI(t))
	hook := signedWebhook(t, client)
	body := replace(pushPayload, `"path_with_namespace":"`+repository+`"`, `"path_with_namespace":"example-org/not-allowed","web_url":"https://example.com/"`)
	delivery, ok := hook.Preflight(sign(pushHook, body, time.Now()))
	if !ok {
		t.Fatal("authentic header rejected")
	}
	if _, err := delivery.Decode([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if got, err := delivery.Repositories(t.Context()); err != nil || len(got) != 0 {
		t.Fatalf("out-of-scope Repositories() = %v, %v", got, err)
	}
}

func signedWebhook(t *testing.T, client *gitlab.Client) *gitlab.Webhook {
	t.Helper()
	hook, err := gitlab.NewWebhook(client, gitlab.WebhookOptions{
		Mode: gitlab.WebhookSigning, Secret: "whsec_" + base64.StdEncoding.EncodeToString([]byte(signingBytes)), Match: allowProject,
	})
	if err != nil {
		t.Fatal(err)
	}
	return hook
}

func sign(event, payload string, at time.Time) http.Header {
	stamp := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(signingBytes))
	_, _ = fmt.Fprintf(mac, "%s.%s.%s", messageID, stamp, payload)
	h := make(http.Header)
	h.Set(eventHeader, event)
	h.Set(idHeader, messageID)
	h.Set(timestampHeader, stamp)
	h.Set(signatureHeader, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return h
}

func allowProject(repo vcs.Repository) bool {
	return strings.EqualFold(repo.FullName, repository) && !repo.Archived && !repo.Disabled
}

func noAPI(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected API request to %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func serveHookAPI(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case userAPI:
		_, _ = fmt.Fprint(w, workerAccount)
	case projectByID:
		_, _ = fmt.Fprint(w, projectDetails)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func replace(text, old, replacement string) string { return strings.Replace(text, old, replacement, 1) }
