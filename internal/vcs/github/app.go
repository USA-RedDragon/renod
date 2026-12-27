package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// AppBotID resolves the bot account's user ID using an installation of this App.
// A successful lookup is cached; failures are retried on a later call.
func (c *Client) AppBotID(ctx context.Context, installationID int64) (int64, error) {
	if id := c.botID.Load(); id != 0 {
		return id, nil
	}
	select {
	case c.botLookup <- struct{}{}:
		defer func() { <-c.botLookup }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if id := c.botID.Load(); id != 0 {
		return id, nil
	}
	id, err := c.lookupBotID(ctx, installationID)
	if err != nil {
		return 0, err
	}
	c.botID.Store(id)
	return id, nil
}

func (c *Client) lookupBotID(ctx context.Context, installationID int64) (int64, error) {
	if !c.begin() {
		return 0, context.Canceled
	}
	defer c.mintWorkers.Done()
	if installationID <= 0 {
		return 0, errors.New("missing installation ID for App bot lookup")
	}
	jwt, err := c.jwt()
	if err != nil {
		return 0, err
	}
	var app struct {
		ID   int64  `json:"id"`
		Slug string `json:"slug"`
	}
	if _, err := do(ctx, c.http, http.MethodGet, c.endpoint+"/app", jwt, nil, &app); err != nil {
		return 0, botLookupError(ctx, "get authenticated GitHub App", err)
	}
	if app.ID != c.appID || app.Slug == "" {
		return 0, errors.New("GitHub did not return the configured App ID and slug")
	}
	token, err := c.installationToken(ctx, jwt, installationID, tokenRequest{Permissions: map[string]string{"metadata": "read"}})
	if err != nil {
		return 0, botLookupError(ctx, "mint GitHub App identity lookup token", err)
	}
	if token == "" {
		return 0, errors.New("GitHub did not return an installation token for App bot lookup")
	}
	defer c.DiscardToken(ctx, token)
	return c.botUserID(ctx, app.Slug+"[bot]", token)
}

func (c *Client) botUserID(ctx context.Context, login, token string) (int64, error) {
	var user struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
		Type  string `json:"type"`
	}
	if _, err := do(ctx, c.installationHTTP, http.MethodGet, c.endpoint+"/users/"+url.PathEscape(login), token, nil, &user); err != nil {
		return 0, botLookupError(ctx, "get GitHub App bot user", err)
	}
	if user.ID <= 0 || user.Type != "Bot" || !strings.EqualFold(user.Login, login) {
		return 0, errors.New("GitHub did not return the expected App bot user")
	}
	return user.ID, nil
}

func botLookupError(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", operation, ctx.Err())
	}
	var status *StatusError
	if errors.As(err, &status) {
		return fmt.Errorf("%s: HTTP %d", operation, status.Status)
	}
	return fmt.Errorf("%s: GitHub API request failed", operation)
}
