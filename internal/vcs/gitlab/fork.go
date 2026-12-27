package gitlab

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	forkBatchSize      = 25
	forkField          = "isForked"
	errUnsupportedFork = vcs.UpstreamError("GitLab forks=false requires GitLab 19.2 or later; set forks=true to allow forks")
	errUnknownFork     = vcs.UpstreamError("GitLab did not return complete project fork status")
)

type forkResult struct {
	FullPath string `json:"fullPath"`
	Forked   *bool  `json:"isForked"`
}

type graphError struct {
	Extensions struct {
		Code  string `json:"code"`
		Type  string `json:"typeName"`
		Field string `json:"fieldName"`
	} `json:"extensions"`
}

func (c *Client) resolvePageForks(ctx context.Context, projects []project) error {
	if !c.excludeForks {
		return nil
	}
	pending := make([]*project, 0, len(projects))
	for i := range projects {
		p := &projects[i]
		if p.valid() && !p.forked() {
			m := p.metadata()
			if !m.Archived && !m.Disabled {
				pending = append(pending, p)
			}
		}
	}
	for batch := range slices.Chunk(pending, forkBatchSize) {
		if err := c.resolveForks(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) projectForkAllowed(ctx context.Context, p *project) (bool, error) {
	if !c.excludeForks {
		return true, nil
	}
	if !p.forked() {
		if err := c.resolveForks(ctx, []*project{p}); err != nil {
			return false, err
		}
	}
	return !p.forked(), nil
}

func (c *Client) resolveForks(ctx context.Context, projects []*project) error {
	var query strings.Builder
	query.WriteString("query(")
	variables := make(map[string]string, len(projects))
	for i, p := range projects {
		name := "n" + strconv.Itoa(i)
		variables[name] = p.FullName
		fmt.Fprintf(&query, "$%s: ID! ", name)
	}
	query.WriteString(") {")
	for i := range projects {
		fmt.Fprintf(&query, " p%d: project(fullPath: $n%d) { fullPath %s }", i, i, forkField)
	}
	query.WriteString(" }")
	body, err := json.Marshal(struct {
		Query     string            `json:"query"`
		Variables map[string]string `json:"variables"`
	}{Query: query.String(), Variables: variables})
	if err != nil {
		return vcs.UpstreamError("cannot encode GitLab fork query")
	}
	var reply struct {
		Data   map[string]*forkResult `json:"data"`
		Errors []graphError           `json:"errors"`
	}
	endpoint := strings.TrimSuffix(c.endpoint, apiSuffix+"/") + "/api/graphql"
	if _, err := c.request(ctx, http.MethodPost, endpoint, bytes.NewReader(body), &reply); err != nil {
		return err
	}
	for _, issue := range reply.Errors {
		e := issue.Extensions
		if e.Code == "undefinedField" && e.Type == "Project" && e.Field == forkField {
			return errUnsupportedFork
		}
	}
	if len(reply.Errors) != 0 || len(reply.Data) != len(projects) {
		return errUnknownFork
	}
	for i, p := range projects {
		got := reply.Data["p"+strconv.Itoa(i)]
		if got == nil || got.Forked == nil || !strings.EqualFold(got.FullPath, p.FullName) {
			return errUnknownFork
		}
		p.hiddenFork = *got.Forked
	}
	return nil
}
