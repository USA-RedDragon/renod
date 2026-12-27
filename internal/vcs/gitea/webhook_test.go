package gitea_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/vcs/vcstest"
)

const (
	signature   = "X-Gitea-Signature"
	eventHeader = "X-Gitea-Event"
	push        = "push"
	issues      = "issues"
	pull        = "pull_request"
	pushBody    = `"ref":"refs/heads/main","before":"aaa","after":"bbb"`
	humanEdit   = `"action":"edited","sender":{"id":10},"issue":{"user":{"id":7},"body":"new"},"changes":{"body":{"from":"old"}}`
)

func signed(event, fields string) vcstest.Request {
	body := []byte(`{"repository":{"id":1,"full_name":"example-org/library","default_branch":"main"},` + fields + `}`)
	mac := hmac.New(sha256.New, []byte(hookKey))
	mac.Write(body)
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set(eventHeader, event)
	h.Set(eventHeader+"-Type", event)
	h.Set(signature, hex.EncodeToString(mac.Sum(nil)))
	return vcstest.Request{Headers: h, Body: body}
}

func TestWebhookContract(t *testing.T) {
	t.Parallel()
	c := client(t, func(w http.ResponseWriter, r *http.Request, root string) {
		if r.URL.Path != detailPath {
			t.Error(r.URL.Path)
		}
		fmt.Fprint(w, metadata(root, lib, 1))
	})
	vcstest.Run(t, vcstest.Fixture{
		Decoder: c, SignatureHeader: signature, Repository: lib,
		Push:      signed(push, pushBody),
		Feature:   signed(push, `"ref":"refs/heads/topic","before":"aaa","after":"bbb"`),
		BodyEdit:  signed(issues, humanEdit),
		TitleEdit: signed(issues, `"action":"edited","sender":{"id":10},"issue":{"user":{"id":7}},"changes":{"title":{"from":"old"}}`),
		SelfEdit:  signed(issues, `"action":"edited","sender":{"id":7},"issue":{"user":{"id":7},"body":"new"},"changes":{"body":{"from":"old"}}`),
	})
}

func TestEvents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, event, fields string
		accept              bool
	}{
		{"deletion", push, `"ref":"refs/heads/main","before":"aaa","after":"0000"`, false},
		{"test delivery", push, `"ref":"refs/heads/main","before":"aaa","after":"aaa"`, false},
		{"missing actor", issues, `"action":"edited","issue":{"user":{"id":7},"body":"new"},"changes":{"body":{"from":"old"}}`, false},
		{"other issue", issues, `"action":"edited","sender":{"id":8},"issue":{"user":{"id":8},"body":"new"},"changes":{"body":{"from":"old"}}`, false},
		{"bot closes", pull, `"action":"closed","sender":{"id":7},"pull_request":{"head":{"ref":"renovate/example"}}`, false},
		{"another bot closes", pull, `"action":"closed","sender":{"id":8,"type":"Bot"},"pull_request":{"head":{"ref":"renovate/example"}}`, true},
		{"wrong head", pull, `"action":"closed","sender":{"id":8},"pull_request":{"head":{"ref":"topic"}}`, false},
		{"PR edit", pull, `"action":"edited","sender":{"id":8},"pull_request":{"head":{"ref":"renovate/example"},"body":"new"},"changes":{"body":{"from":"old"}}`, true},
		{"mismatch", pull, humanEdit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := client(t, func(w http.ResponseWriter, _ *http.Request, root string) {
				if !tc.accept {
					t.Error("unnecessary API lookup")
				}
				fmt.Fprint(w, metadata(root, lib, 1))
			})
			req := signed(tc.event, tc.fields)
			d, ok := c.Preflight(req.Headers)
			if !ok {
				t.Fatal("preflight failed")
			}
			if _, err := d.Decode(req.Body); err != nil {
				t.Fatal(err)
			}
			repos, err := d.Repositories(t.Context())
			if err != nil || tc.accept != (len(repos) == 1) {
				t.Fatalf("targets=%v error=%v", repos, err)
			}
		})
	}
}
