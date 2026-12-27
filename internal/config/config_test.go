package config_test

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/goccy/go-yaml"
)

const (
	repositoriesEnv = "REPOSITORIES"
	providerEnv     = "PROVIDER"
)

func load(env map[string]string) (*config.Config, error) {
	return configulator.New(config.ConfigSchema()).
		WithEnvironmentVariables(&configulator.EnvironmentVariableOptions{Separator: "_"}).
		WithEnviron(func(k string) (string, bool) { v, ok := env[k]; return v, ok }).
		Load()
}

func validEnv() map[string]string {
	return map[string]string{
		"GITHUB_APP_ID":         "1",
		"GITHUB_PRIVATE_KEY":    "key",
		"GITHUB_WEBHOOK_SECRET": "secret",
		repositoriesEnv:         "example-org/*,alice/tool",
	}
}

func TestLoadDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := load(validEnv())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Repositories) != 2 || cfg.Repositories[1] != "alice/tool" {
		t.Errorf("repositories = %q", cfg.Repositories)
	}
	if cfg.Provider != "github" || !cfg.Forks || !cfg.Schedule.Enabled || cfg.Schedule.Interval != time.Hour || cfg.Jobs.Concurrency != 2 {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
}

func TestRequired(t *testing.T) {
	t.Parallel()
	for name := range validEnv() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			delete(env, name)
			_, err := load(env)
			var required *configulator.RequiredError
			if !errors.As(err, &required) {
				t.Errorf("got %v, want a RequiredError", err)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		env, value string
		want       error
	}{
		{"LOG_LEVEL", "loud", config.ErrInvalidLogLevel},
		{providerEnv, "unknown", config.ErrInvalidProvider},
		{"GITHUB_APP_ID", "-1", config.ErrInvalidAppID},
		{repositoriesEnv, "example-org/[", config.ErrInvalidRepositories},
		{"SCHEDULE_INTERVAL", "1s", config.ErrInvalidInterval},
		{"JOBS_CONCURRENCY", "0", config.ErrInvalidConcurrency},
	}
	for _, tt := range tests {
		t.Run(tt.env, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			env[tt.env] = tt.value
			if _, err := load(env); !errors.Is(err, tt.want) {
				t.Errorf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestEndpoint(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, endpoint string
		valid          bool
	}{
		{name: "enterprise", endpoint: "https://git.example.org/api/v3/", valid: true},
		{name: "loopback", endpoint: "http://127.0.0.1:8181", valid: true},
		{name: "relative", endpoint: "git.example.org/api/v3"},
		{name: "wrong scheme", endpoint: "ftp://git.example.org"},
		{name: "missing host", endpoint: "https://:443"},
		{name: "query", endpoint: "https://git.example.org/api?v=3"},
		{name: "fragment", endpoint: "https://git.example.org/api#v3"},
		{name: "user info", endpoint: "https://alice@git.example.org"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			env["GITHUB_ENDPOINT"] = tt.endpoint
			cfg, err := load(env)
			if tt.valid {
				if err != nil {
					t.Fatal(err)
				}
				if cfg.GitHub.Endpoint != tt.endpoint {
					t.Errorf("endpoint = %q, want %q", cfg.GitHub.Endpoint, tt.endpoint)
				}
			} else if !errors.Is(err, config.ErrInvalidEndpoint) {
				t.Errorf("load endpoint %q: got %v, want %v", tt.endpoint, err, config.ErrInvalidEndpoint)
			}
		})
	}
}

func TestZeroPort(t *testing.T) {
	t.Parallel()
	env := validEnv()
	env["HTTP_PORT"] = "0"
	if _, err := load(env); !errors.Is(err, config.ErrInvalidPort) {
		t.Errorf("load with HTTP port zero: got %v, want %v", err, config.ErrInvalidPort)
	}
}

func TestEmptyRepositories(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "config.yaml")
	c := configulator.New(config.ConfigSchema()).WithFile(&configulator.FileOptions{
		Explicit: file,
		Decoders: configulator.Decoders{".yaml": yaml.Unmarshal},
	}).WithReadFile(func(string) ([]byte, error) {
		return []byte("github:\n  app-id: 1\n  private-key: key\n  webhook-secret: secret\nrepositories: []\n"), nil
	})
	if _, err := c.Load(); !errors.Is(err, config.ErrEmptyRepositories) {
		t.Errorf("load with empty repositories: got %v, want %v", err, config.ErrEmptyRepositories)
	}
}
