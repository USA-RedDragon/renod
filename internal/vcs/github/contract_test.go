package github_test

import (
	"context"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/vcstest"
)

func TestWebhookContract(t *testing.T) {
	t.Parallel()

	signed := func(event, body string) vcstest.Request {
		return vcstest.Request{Headers: signedRequest(t.Context(), event, body).Header, Body: []byte(body)}
	}
	edit := issueEdit(humanActor, appActor)
	vcstest.Run(t, vcstest.Fixture{
		Decoder: &github.Webhook{
			Secret:   []byte(secret),
			Filter:   filter.New([]string{ownerGlob}, true),
			AppBotID: func(context.Context, int64) (int64, error) { return appUserID, nil },
		},
		SignatureHeader: signatureHeader,
		Repository:      app,
		Push:            signed(push, `{"ref":"refs/heads/main",`+repo+`}`),
		Feature:         signed(push, `{"ref":"refs/heads/feature",`+repo+`}`),
		BodyEdit:        signed(issues, edit),
		TitleEdit:       signed(issues, strings.Replace(edit, `"body"`, `"title"`, 1)),
		SelfEdit:        signed(issues, issueEdit(appActor, appActor)),
	})
}
