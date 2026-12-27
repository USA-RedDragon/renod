package config_test

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
)

const (
	gitLabEndpointPath = "gitlab.endpoint"
	gitLabEndpointEnv  = "GITLAB_ENDPOINT"
	gitLabTokenEnv     = "GITLAB_TOKEN"
	gitLabHookEnv      = "GITLAB_WEBHOOK_SECRET"
	gitLabModeEnv      = "GITLAB_WEBHOOK_MODE"
	gitLabToken        = "example-worker-token"
	gitLabAPI          = "https://example.com/git/api/v4/"
)

func gitLabEnv() map[string]string {
	return map[string]string{
		providerEnv: config.ProviderGitLab, repositoriesEnv: "example-org/team/*", gitLabEndpointEnv: gitLabAPI,
		gitLabTokenEnv: gitLabToken, gitLabHookEnv: "whsec_" + base64.StdEncoding.EncodeToString([]byte(strings.Repeat("a", 32))),
	}
}

func TestLoadGitLabWithoutGitHubSecrets(t *testing.T) {
	t.Parallel()
	cfg, err := load(gitLabEnv())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Provider != config.ProviderGitLab || cfg.GitLab.Endpoint != gitLabAPI || cfg.GitLab.Token != gitLabToken || cfg.GitLab.WebhookMode != "signing" {
		t.Error("GitLab settings or signing default did not load")
	}
}

func TestGitLabRequiredFields(t *testing.T) {
	t.Parallel()
	for envName, path := range map[string]string{gitLabEndpointEnv: gitLabEndpointPath, gitLabTokenEnv: "gitlab.token", gitLabHookEnv: "gitlab.webhook-secret"} {
		t.Run(envName, func(t *testing.T) {
			t.Parallel()
			env := gitLabEnv()
			delete(env, envName)
			_, err := load(env)
			var required *configulator.RequiredError
			if !errors.As(err, &required) || required.Path != path {
				t.Fatalf("load error = %v; want required field %s", err, path)
			}
		})
	}
}

func TestGitLabRejectsRedactedBadSettings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ field, value, path string }{
		{gitLabEndpointEnv, "https://" + gitLabToken + "@example.com/api/v4/", gitLabEndpointPath},
		{gitLabEndpointEnv, "https://example.com/api/v4/?key=" + gitLabToken, gitLabEndpointPath},
		{gitLabModeEnv, "auto", "gitlab.webhook-mode"},
		{gitLabModeEnv, config.GitLabWebhookDisabled, "gitlab.webhook-secret"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Parallel()
			env := gitLabEnv()
			env[tc.field] = tc.value
			_, err := load(env)
			if err == nil || strings.Contains(err.Error(), gitLabToken) || !strings.Contains(err.Error(), tc.path) {
				t.Errorf("configuration error = %v; want redacted error for %s", err, tc.path)
			}
		})
	}
}

func TestGitLabExplicitTokenAndPollingModes(t *testing.T) {
	t.Parallel()
	env := gitLabEnv()
	const legacyMode = "token"
	env[gitLabModeEnv] = legacyMode
	env[gitLabHookEnv] = "example-webhook-secret"
	if cfg, err := load(env); err != nil || cfg.GitLab.WebhookMode != legacyMode {
		t.Errorf("explicit legacy token mode error = %v", err)
	}
	env[gitLabModeEnv] = config.GitLabWebhookDisabled
	delete(env, gitLabHookEnv)
	if cfg, err := load(env); err != nil || cfg.GitLab.WebhookMode != config.GitLabWebhookDisabled {
		t.Errorf("explicit polling-only mode error = %v", err)
	}
}
