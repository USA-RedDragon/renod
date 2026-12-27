package config_test

import (
	"strings"
	"testing"
)

func TestForgeConfiguration(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{"gitea", "forgejo"} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			prefix := strings.ToUpper(provider) + "_"
			env := map[string]string{providerEnv: provider, repositoriesEnv: "example-org/*", prefix + "ENDPOINT": "https://git.example.com/forge/", prefix + "TOKEN": "fixture", prefix + "WEBHOOK_SECRET": "signature", prefix + "CA_FILE": "trust.pem"}
			if _, err := load(env); err != nil {
				t.Fatal(err)
			}
			for _, field := range []string{"TOKEN", "WEBHOOK_SECRET", "ENDPOINT"} {
				key := prefix + field
				value := env[key]
				delete(env, key)
				if _, err := load(env); err == nil {
					t.Errorf("missing %s accepted", key)
				}
				env[key] = value
			}
			for _, endpoint := range []string{"http://git.example.com", "https://git.example.com/api/v1/", "https://user@git.example.com/", "https://git.example.com/?", "https://git.example.com/#", "https://git.example.com/../x", "https://git.example.com/%2e%2e/", "https://git.example.com//x"} {
				env[prefix+"ENDPOINT"] = endpoint
				if _, err := load(env); err == nil {
					t.Errorf("unsafe root %q accepted", endpoint)
				}
			}
		})
	}
}
