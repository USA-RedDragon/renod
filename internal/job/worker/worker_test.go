package worker_test

import (
	"os"
	"slices"
	"testing"

	"github.com/USA-RedDragon/renod/internal/job/worker"
	"github.com/goccy/go-yaml"
)

func TestWrap(t *testing.T) {
	t.Parallel()

	command := []string{"/path with spaces/custom-renovate", "--flag=two words", "", "$(literal)"}
	argv := worker.Wrap("custom-node", command)
	if len(argv) < 6 {
		t.Fatalf("missing wrapper arguments: %q", argv)
	}
	if want := []string{"custom-node", "--input-type=commonjs", "-e"}; !slices.Equal(argv[:3], want) || argv[3] == "" {
		t.Fatalf("expected Node with the wrapper script, got %q and %d script bytes", argv[:3], len(argv[3]))
	}
	want := append([]string{"--", "--inherit-worker-group"}, command...)
	if !slices.Equal(argv[4:], want) {
		t.Fatalf("worker arguments = %q, want %q", argv[4:], want)
	}
}

func TestManifestParity(t *testing.T) {
	t.Parallel()

	manifest, err := os.ReadFile("../../../job.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var job struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Name string   `yaml:"name"`
						Args []string `yaml:"args"`
					} `yaml:"containers"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(manifest, &job); err != nil {
		t.Fatal(err)
	}
	for _, container := range job.Spec.Template.Spec.Containers {
		if container.Name != "renovate" {
			continue
		}
		want := worker.Wrap("node", []string{"renovate"})[:4]
		if !slices.Equal(container.Args, want) {
			t.Fatal("Kubernetes wrapper differs from embedded worker; run go generate ./internal/job/worker")
		}
		return
	}
	t.Fatal("Renovate container missing from the example Job")
}

func TestRateLimitExitCode(t *testing.T) {
	t.Parallel()

	if worker.RateLimitExitCode != 75 {
		t.Fatalf("retry exit code = %d, want 75", worker.RateLimitExitCode)
	}
}
