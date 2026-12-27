package forgeapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	pushEvent  = "push"
	issueEvent = "issues"
	pullEvent  = "pull_request"
)

type actor struct {
	ID int64 `json:"id"`
}
type payload struct {
	Repository struct {
		ID            int64  `json:"id"`
		FullName      string `json:"full_name"`
		DefaultBranch string `json:"default_branch"`
	} `json:"repository"`
	Ref     string `json:"ref"`
	Before  string `json:"before"`
	After   string `json:"after"`
	Action  string `json:"action"`
	Sender  actor  `json:"sender"`
	Changes struct {
		Body struct {
			From *string `json:"from"`
		} `json:"body"`
	} `json:"changes"`
	Issue *struct {
		User actor  `json:"user"`
		Body string `json:"body"`
	} `json:"issue"`
	Pull *struct {
		Head struct {
			Ref string `json:"ref"`
		} `json:"head"`
		Body string `json:"body"`
	} `json:"pull_request"`
}

type delivery struct {
	client    *Client
	event     string
	signature [sha256.Size]byte
	payload   payload
}

// Preflight accepts only native signed JSON deliveries.
func (c *Client) Preflight(h http.Header) (vcs.Delivery, bool) {
	media, _, err := mime.ParseMediaType(h.Get("Content-Type"))
	sig := h.Values(c.protocol.Signature)
	if err != nil || media != "application/json" || len(sig) != 1 || len(sig[0]) != hex.EncodedLen(sha256.Size) || len(c.secret) == 0 {
		return nil, false
	}
	d := &delivery{client: c, event: "other"}
	if _, err := hex.Decode(d.signature[:], []byte(sig[0])); err != nil {
		return nil, false
	}
	events, types := h.Values(c.protocol.Event), h.Values(c.protocol.EventType)
	if len(events) == 1 && len(types) == 1 && events[0] == types[0] {
		switch events[0] {
		case pushEvent, issueEvent, pullEvent:
			d.event = events[0]
		}
	}
	return d, true
}

func (d *delivery) Decode(body []byte) (string, error) {
	mac := hmac.New(sha256.New, d.client.secret)
	mac.Write(body)
	if !hmac.Equal(mac.Sum(nil), d.signature[:]) {
		return "", vcs.ErrSignature
	}
	if err := json.Unmarshal(body, &d.payload); err != nil {
		return d.event, vcs.InvalidError("invalid JSON payload")
	}
	return d.event, nil
}

func (p *payload) changed(body string) bool {
	from := p.Changes.Body.From
	return p.Action == "edited" && from != nil && *from != body
}

func (p *payload) target(event string, bot int64) bool {
	if event == pushEvent {
		return p.Action == "" && p.Repository.DefaultBranch != "" && p.Ref == "refs/heads/"+p.Repository.DefaultBranch && p.Before != "" && p.Before != p.After && strings.Trim(p.After, "0") != ""
	}
	if p.Sender.ID <= 0 || p.Sender.ID == bot {
		return false
	}
	switch event {
	case issueEvent:
		return p.Issue != nil && p.Issue.User.ID == bot && p.changed(p.Issue.Body)
	case pullEvent:
		return p.Pull != nil && strings.HasPrefix(p.Pull.Head.Ref, "renovate/") && (p.Action == "closed" || p.changed(p.Pull.Body))
	}
	return false
}

func (d *delivery) Repositories(ctx context.Context) ([]string, error) {
	repo := d.payload.Repository
	if repo.ID <= 0 || !d.payload.target(d.event, d.client.botID) {
		return nil, nil
	}
	if err := d.client.authorize(ctx, repo.FullName, repo.ID); err != nil {
		if errors.Is(err, vcs.ErrNotAccessible) {
			return nil, nil
		}
		return nil, vcs.UpstreamError("cannot verify repository access")
	}
	return []string{repo.FullName}, nil
}
