package forgejo_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgejo"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/vcstest"
)

const (
	signature   = "X-Forgejo-Signature"
	eventHeader = "X-Forgejo-Event"
	push        = "push"
	issues      = "issues"
	lib         = "example-org/library"
	hookKey     = "fixture-hmac"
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
	s := httptest.NewUnstartedServer(nil)
	s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/user":
			fmt.Fprint(w, `{"id":7}`)
		case "/api/v1/repos/" + lib:
			fmt.Fprintf(w, `{"id":1,"full_name":"example-org/library","clone_url":"%s/example-org/library.git","fork":false,"has_pull_requests":true,"permissions":{"pull":true,"push":true}}`, s.URL)
		default:
			t.Error(r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	s.StartTLS()
	defer s.Close()
	protocol := forgejo.Protocol()
	c := protocol.New(s.URL, "fixture", hookKey, filter.NewWithNames([]string{lib}, false, protocol.Names()), s.Client())
	if _, err := c.Identify(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := signed(push, pushBody)
	req.Headers.Set("X-Gitea-Signature", req.Headers.Get(signature))
	req.Headers.Del(signature)
	if _, ok := c.Preflight(req.Headers); ok {
		t.Fatal("accepted only compatibility signature")
	}
	vcstest.Run(t, vcstest.Fixture{
		Decoder: c, SignatureHeader: signature, Repository: lib,
		Push:      signed(push, pushBody),
		Feature:   signed(push, `"ref":"refs/heads/topic","before":"aaa","after":"bbb"`),
		BodyEdit:  signed(issues, humanEdit),
		TitleEdit: signed(issues, `"action":"edited","sender":{"id":10},"issue":{"user":{"id":7}},"changes":{"title":{"from":"old"}}`),
		SelfEdit:  signed(issues, `"action":"edited","sender":{"id":7},"issue":{"user":{"id":7},"body":"new"},"changes":{"body":{"from":"old"}}`),
	})
}
