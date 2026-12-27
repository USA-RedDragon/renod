package config_test

import (
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	cpflag "github.com/USA-RedDragon/configulator/v2/flags/pflag"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/goccy/go-yaml"
	"github.com/spf13/pflag"
)

const (
	statePath   = "/example/state"
	deadlineKey = "JOBS_DEADLINE"
	levelKey    = "LOG_LEVEL"
	runnerKey   = "JOBS_RUNNER"
	stateKey    = "JOBS_STATE_DIR"
)

func TestLocalSettings(t *testing.T) {
	t.Parallel()
	env := validEnv()
	cfg, err := load(env)
	if err != nil || cfg.Jobs.Runner != "kubernetes" || cfg.Jobs.Deadline != nil || cfg.Jobs.Retention != 0 || !slices.Equal(cfg.Jobs.Command, []string{"renovate"}) {
		t.Fatalf("compatibility defaults: %v", err)
	}
	env[runnerKey] = config.RunnerLocal
	env[stateKey] = statePath
	env["JOBS_RETENTION"] = "9m"
	env[deadlineKey] = "10s"
	env["JOBS_COMMAND"] = "/example/renovate,--debug"
	cfg, err = load(env)
	if err != nil || cfg.Jobs.Runner != config.RunnerLocal || cfg.Jobs.StateDir != statePath || cfg.Jobs.Deadline == nil || *cfg.Jobs.Deadline != 10*time.Second || cfg.Jobs.Retention != 9*time.Minute || !slices.Equal(cfg.Jobs.Command, []string{"/example/renovate", "--debug"}) {
		t.Fatalf("local values: %v", err)
	}
}

func TestLocalValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ field, value string }{
		{runnerKey, "unknown"},
		{stateKey, ""},
		{stateKey, "relative/path"},
		{"JOBS_COMMAND", "./worker"},
		{"JOBS_WORKER_CONFIG", "relative/path"},
		{"JOBS_RETENTION", "-1s"},
		{deadlineKey, "0s"},
		{deadlineKey, "-1s"},
		{deadlineKey, "61m"},
	} {
		t.Run(tc.field+tc.value, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			env[runnerKey] = config.RunnerLocal
			env[stateKey] = statePath
			env[tc.field] = tc.value
			if _, err := load(env); err == nil {
				t.Fatal("invalid local configuration accepted")
			}
		})
	}
}

func TestLocalFlagsAndWorkerEnv(t *testing.T) {
	t.Parallel()
	env := validEnv()
	env[runnerKey] = "kubernetes"
	for _, key := range []string{levelKey, "RENOVATE_TOKEN", "GITHUB_PRIVATE_KEY", "RENOVATE_ENDPOINT", "PATH"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			c := configulator.New(config.ConfigSchema()).WithFile(&configulator.FileOptions{Explicit: "settings.yaml", Decoders: configulator.Decoders{".yaml": yaml.Unmarshal}}).WithReadFile(func(string) ([]byte, error) {
				return []byte("jobs:\n  state-dir: /example/state\n  env:\n    " + key + ": debug\n"), nil
			}).WithEnvironmentVariables(&configulator.EnvironmentVariableOptions{Separator: "_"}).WithEnviron(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
			flags := pflag.NewFlagSet("settings", pflag.ContinueOnError)
			cpflag.Bind(c, flags, config.ConfigPFlagHooks(), nil)
			if err := flags.Parse([]string{"--jobs.runner=local"}); err != nil {
				t.Fatal(err)
			}
			cfg, err := c.Load()
			if key == levelKey {
				if err != nil || cfg.Jobs.Runner != config.RunnerLocal || cfg.Jobs.Env[key] != "debug" {
					t.Fatalf("worker env or flag missing: %v", err)
				}
			} else if err == nil {
				t.Fatal("unsafe override accepted")
			}
		})
	}
}
