package config_test

import (
	"testing"
)

func TestIgnoreBotsConfig(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, value string
		want        bool
	}{
		{name: "default"},
		{name: "explicit false", value: "false"},
		{name: "explicit true", value: "true", want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := validEnv()
			if tt.value != "" {
				env["GITHUB_IGNORE_BOTS"] = tt.value
			}
			cfg, err := load(env)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.GitHub.IgnoreBots != tt.want {
				t.Errorf("github.ignore-bots = %t, want %t", cfg.GitHub.IgnoreBots, tt.want)
			}
		})
	}
}
