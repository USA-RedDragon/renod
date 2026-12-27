package gitlab_test

import (
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/vcstest"
)

func TestWebhookProviderContract(t *testing.T) {
	t.Parallel()
	client := apiClient(t, serveHookAPI)
	hook := signedWebhook(t, client)
	now := time.Now()
	req := func(event, body string) vcstest.Request {
		return vcstest.Request{Headers: sign(event, body, now), Body: []byte(body)}
	}
	vcstest.Run(t, vcstest.Fixture{
		Decoder: hook, SignatureHeader: signatureHeader, Repository: repository,
		Push: req(pushHook, pushPayload), Feature: req(pushHook, replace(pushPayload, mainRef, featureRef)),
		BodyEdit:  req(issueHook, issuePayload),
		TitleEdit: req(issueHook, replace(issuePayload, descriptionDiff, `"title":{"previous":"old","current":"new"}`)),
		SelfEdit:  req(issueHook, replace(issuePayload, otherActor, selfActor)),
	})
}

func TestGitLabProviderContracts(t *testing.T) {
	t.Parallel()
	names := gitlab.Names()
	if !names.Valid("Example-Org/team/library") || names.Canonical("Example-Org/team/library") != repository || names.Canonical("EXAMPLE-ORG/Team/*") != "example-org/team/*" {
		t.Fatal("GitLab name rules must accept subgroups and canonicalize names and globs")
	}
	const endpoint = "https://example.com/git/api/v4"
	platform, err := gitlab.Platform(endpoint)
	if err != nil || platform.Name != "gitlab" || platform.Endpoint != endpoint+"/" || platform.Deadline <= 0 {
		t.Fatalf("Platform() = %+v, %v; want GitLab and canonical API v4 endpoint", platform, err)
	}
}
