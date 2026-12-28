package config_test

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/USA-RedDragon/configulator/v2"
	cpflag "github.com/USA-RedDragon/configulator/v2/flags/pflag"
	"github.com/USA-RedDragon/renod/internal/config"
	"github.com/goccy/go-yaml"
	"github.com/spf13/pflag"
)

const retryKey = "JOBS_RETRY_ON_RATE_LIMIT"

func TestKubernetesRetryOnRateLimitRequiresAnnotation(t *testing.T) {
	t.Parallel()
	env := validEnv()
	env[retryKey] = strconv.FormatBool(true)
	_, err := load(env)
	if err == nil || !strings.Contains(err.Error(), "jobs.retry-on-rate-limit") || !strings.Contains(err.Error(), "renod/retry-on-rate-limit") || !strings.Contains(err.Error(), "Job template") {
		t.Fatalf("Kubernetes retry configuration: got %v, want a Job template annotation diagnostic", err)
	}
	env[retryKey] = strconv.FormatBool(false)
	if _, err := load(env); err != nil {
		t.Fatalf("Kubernetes retry explicitly disabled: %v", err)
	}
}

func TestHostRetryOnRateLimitIsOptIn(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{config.RunnerLocal, config.RunnerDocker} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			if backend == config.RunnerDocker {
				env = dockerEnv()
			}
			env[runnerKey], env[stateKey] = backend, statePath
			cfg, err := load(env)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Jobs.RetryOnRateLimit {
				t.Fatal("retry enabled by default")
			}
			env[retryKey] = strconv.FormatBool(true)
			cfg, err = load(env)
			if err != nil {
				t.Fatal(err)
			}
			if !cfg.Jobs.RetryOnRateLimit {
				t.Fatal("retry opt-in ignored")
			}
		})
	}
}

func TestRetryOnRateLimitFileAndFlag(t *testing.T) {
	t.Parallel()
	const settingsFile = "settings.yaml"
	env := validEnv()
	env[runnerKey], env[stateKey] = config.RunnerLocal, statePath
	for _, tc := range []struct {
		name string
		args []string
		want bool
	}{
		{name: "file", want: true},
		{name: "flag", args: []string{"--jobs.retry-on-rate-limit=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := configulator.New(config.ConfigSchema()).
				WithFile(&configulator.FileOptions{Explicit: settingsFile, Decoders: configulator.Decoders{filepath.Ext(settingsFile): yaml.Unmarshal}}).
				WithReadFile(func(string) ([]byte, error) { return []byte("jobs:\n  retry-on-rate-limit: true\n"), nil }).
				WithEnvironmentVariables(&configulator.EnvironmentVariableOptions{Separator: "_"}).
				WithEnviron(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
			flags := pflag.NewFlagSet("settings", pflag.ContinueOnError)
			cpflag.Bind(c, flags, config.ConfigPFlagHooks(), nil)
			if err := flags.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			cfg, err := c.Load()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Jobs.RetryOnRateLimit != tc.want {
				t.Errorf("jobs.retry-on-rate-limit = %t, want %t", cfg.Jobs.RetryOnRateLimit, tc.want)
			}
		})
	}
}
