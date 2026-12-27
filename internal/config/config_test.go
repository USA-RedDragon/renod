package config_test

import (
	"errors"
	"testing"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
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
		"REPOSITORIES":          "example-org/*,alice/tool",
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
	if !cfg.Forks || !cfg.Schedule.Enabled || cfg.Schedule.Interval != 15*time.Minute || cfg.Jobs.Concurrency != 2 {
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
		{"GITHUB_APP_ID", "-1", config.ErrInvalidAppID},
		{"REPOSITORIES", "example-org/[", config.ErrInvalidRepositories},
		{"SCHEDULE_INTERVAL", "1s", config.ErrInvalidInterval},
		{"JOBS_CONCURRENCY", "0", config.ErrInvalidConcurrency},
		{"JOBS_POLL_INTERVAL", "1ms", config.ErrInvalidPollInterval},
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
