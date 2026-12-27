package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	pushEvent  = "push"
	issueEvent = "issue"
	mrEvent    = "merge_request"
	otherEvent = "other"
	workItem   = "work_item"
	update     = "update"
	headPrefix = "refs/heads/"
	hookBudget = 4 * time.Second
)

type changeValue struct {
	text string
	seen bool
}

func (v *changeValue) UnmarshalJSON(data []byte) error {
	v.seen = true
	return json.Unmarshal(data, &v.text)
}

type payload struct {
	Kind        string `json:"object_kind"`
	Event       string `json:"event_type"`
	EventName   string `json:"event_name"`
	Ref         string `json:"ref"`
	CheckoutSHA string `json:"checkout_sha"`
	ProjectID   int64  `json:"project_id"`
	User        struct {
		ID int64 `json:"id"`
	} `json:"user"`
	Project struct {
		ID      int64  `json:"id"`
		Name    string `json:"path_with_namespace"`
		Default string `json:"default_branch"`
	} `json:"project"`
	Attributes struct {
		Action        string `json:"action"`
		Type          string `json:"type"`
		AuthorID      int64  `json:"author_id"`
		ProjectID     int64  `json:"project_id"`
		TargetID      int64  `json:"target_project_id"`
		SourceBranch  string `json:"source_branch"`
		SystemStarted bool   `json:"system"`
	} `json:"object_attributes"`
	Changes struct {
		Description struct {
			Previous changeValue `json:"previous"`
			Current  changeValue `json:"current"`
		} `json:"description"`
	} `json:"changes"`
}

type target struct {
	id      int64
	name    string
	ref     string
	actorID int64
	author  int64
}

type delivery struct {
	webhook     *Webhook
	eventHeader string
	signature   messageSignature
	target      target
}

func (d *delivery) Decode(body []byte) (string, error) {
	d.target = target{}
	if d.webhook.signing && !d.signature.matches(d.webhook.key, body) {
		return "", vcs.ErrSignature
	}
	event := eventLabel(d.eventHeader)
	var p *payload
	if err := json.Unmarshal(body, &p); err != nil || p == nil {
		return event, vcs.InvalidError("the GitLab payload is not a JSON object")
	}
	if !p.matchesEvent(d.eventHeader, event) {
		return event, vcs.InvalidError("the GitLab event does not match the payload")
	}
	if event == otherEvent || p.Kind == workItem {
		return event, nil
	}
	if !p.validProject(event) {
		return event, vcs.InvalidError("invalid or inconsistent GitLab project identity")
	}
	if p.triggers(event) {
		d.target = target{id: p.Project.ID, name: p.Project.Name}
		switch event {
		case pushEvent:
			d.target.ref = p.Ref
		case issueEvent:
			d.target.actorID = p.User.ID
			d.target.author = p.Attributes.AuthorID
		case mrEvent:
			d.target.actorID = p.User.ID
		}
	}
	return event, nil
}

func eventLabel(header string) string {
	switch header {
	case "Push Hook":
		return pushEvent
	case "Issue Hook", "Confidential Issue Hook":
		return issueEvent
	case "Merge Request Hook":
		return mrEvent
	default:
		return otherEvent
	}
}

func (p *payload) matchesEvent(header, event string) bool {
	switch event {
	case pushEvent:
		return p.Kind == event && (p.EventName == "" || p.EventName == event)
	case issueEvent:
		if p.Kind != event && p.Kind != workItem {
			return false
		}
		kind := p.Kind
		if header == "Confidential Issue Hook" {
			kind = "confidential_" + kind
		}
		return p.Event == "" || p.Event == kind
	case mrEvent:
		return p.Kind == event && (p.Event == "" || p.Event == event)
	default:
		return header != "" && p.Kind != pushEvent && p.Kind != issueEvent && p.Kind != mrEvent
	}
}

func (p *payload) validProject(event string) bool {
	id := p.Project.ID
	if id <= 0 || !ValidRepository(p.Project.Name) {
		return false
	}
	if p.ProjectID != 0 && p.ProjectID != id {
		return false
	}
	if event == mrEvent {
		return p.Attributes.TargetID == id
	}
	return event != issueEvent || p.Attributes.ProjectID == id
}

func (p *payload) triggers(event string) bool {
	if event == pushEvent {
		branch, ok := strings.CutPrefix(p.Ref, headPrefix)
		return ok && branch != "" && len(branch) <= 1024 && p.CheckoutSHA != "" && (p.Project.Default == "" || branch == p.Project.Default)
	}
	if p.User.ID <= 0 || p.Attributes.SystemStarted {
		return false
	}
	change := p.Changes.Description
	edited := p.Attributes.Action == update && change.Previous.seen && change.Current.seen && change.Previous.text != change.Current.text
	if event == issueEvent {
		return edited && p.Attributes.AuthorID > 0 && (p.Attributes.Type == "" || p.Attributes.Type == "Issue")
	}
	return strings.HasPrefix(p.Attributes.SourceBranch, "renovate/") && (edited || p.Attributes.Action == "close" || p.Attributes.Action == "merge")
}

func (d *delivery) Repositories(ctx context.Context) ([]string, error) {
	target := d.target
	if target.id == 0 || !d.webhook.match(vcs.Repository{FullName: target.name}) {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, hookBudget)
	defer cancel()
	client := d.webhook.client
	if target.actorID != 0 {
		self, err := client.Principal(ctx)
		if err != nil {
			return nil, vcs.UnavailableError("GitLab worker identity unavailable")
		}
		if target.actorID == self || (target.author != 0 && target.author != self) {
			return nil, nil
		}
	}
	p, err := client.project(ctx, strconv.FormatInt(target.id, 10))
	if errors.Is(err, vcs.ErrNotAccessible) {
		return nil, nil
	}
	if err != nil {
		return nil, projectLookupError(ctx, err)
	}
	if p.ID != target.id || !strings.EqualFold(p.FullName, target.name) || !d.webhook.match(p.metadata()) {
		return nil, nil
	}
	if target.ref != "" && target.ref != headPrefix+p.Default {
		return nil, nil
	}
	if err := client.verifyAccess(ctx, &p); err != nil {
		if errors.Is(err, vcs.ErrNotAccessible) {
			return nil, nil
		}
		return nil, projectLookupError(ctx, err)
	}
	allowed, err := client.projectForkAllowed(ctx, &p)
	if err != nil {
		return nil, projectLookupError(ctx, err)
	}
	if !allowed {
		return nil, nil
	}
	return []string{p.FullName}, nil
}

func projectLookupError(ctx context.Context, err error) error {
	var unavailable vcs.UnavailableError
	if ctx.Err() != nil || errors.As(err, &unavailable) {
		return vcs.UnavailableError("GitLab project lookup temporarily unavailable")
	}
	var upstream vcs.UpstreamError
	if errors.As(err, &upstream) {
		return upstream
	}
	return vcs.UpstreamError("GitLab project lookup failed")
}
