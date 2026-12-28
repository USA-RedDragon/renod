//go:build linux || darwin

package cmd_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
)

func TestManualLocalQueue(t *testing.T) {
	t.Parallel()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"JOBS_RUNNER": "local", "JOBS_STATE_DIR": filepath.Join(dir, "queue"), jobsTemplateEnv: "job.yaml", "JOBS_COMMAND": "/unavailable/renovate"}
	if err := command(t, "http://127.0.0.1:1", env, "run", fixtureRepo).Execute(); err == nil {
		t.Fatal("manual client initialized unbound queue")
	}
	bindHost(t, env)

	root := command(t, "http://127.0.0.1:1", env, "run", fixtureRepo, "bad", "example-org/tail")
	var out bytes.Buffer
	root.SetOut(&out)
	if err := root.Execute(); !errors.Is(err, job.ErrInvalidRepository) || out.String() != fixtureRepo+": queued\n" {
		t.Fatalf("partial run: %q %v", out.String(), err)
	}
	root = command(t, "http://127.0.0.1:1", env, "run", fixtureRepo, "example-org/tail")
	out.Reset()
	root.SetOut(&out)
	if err := root.Execute(); err != nil || out.String() != fixtureRepo+": already queued\nexample-org/tail: queued\n" {
		t.Fatalf("resume: %q %v", out.String(), err)
	}
}
