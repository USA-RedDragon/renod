//go:build linux

package cmd_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestOfflineDockerQueue(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	env := map[string]string{"JOBS_RUNNER": "docker", jobsTemplateEnv: "job.yaml", "JOBS_STATE_DIR": filepath.Join(dir, "queue"), "JOBS_DOCKER_NETWORK": "example-net", "JOBS_DOCKER_IMAGE": "sha256:" + strings.Repeat("a", 64), "JOBS_DOCKER_SOCKET": filepath.Join(dir, "missing")}
	if err := command(t, "http://127.0.0.1:1", env, "run", fixtureRepo).Execute(); err == nil {
		t.Fatal("manual client initialized unbound queue")
	}
	bindHost(t, env)

	for _, want := range []string{"queued", "already queued"} {
		root := command(t, "http://127.0.0.1:1", env, "run", fixtureRepo)
		var out bytes.Buffer
		root.SetOut(&out)
		if err := root.Execute(); err != nil || out.String() != fixtureRepo+": "+want+"\n" {
			t.Fatalf("offline enqueue: %q %v", out.String(), err)
		}
	}
}
