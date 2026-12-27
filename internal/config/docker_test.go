package config_test

import (
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/config"
)

const (
	imageKey   = "JOBS_DOCKER_IMAGE"
	networkKey = "JOBS_DOCKER_NETWORK"
	socketKey  = "JOBS_DOCKER_SOCKET"
	memoryKey  = "JOBS_DOCKER_MEMORY"
	tmpKey     = "JOBS_DOCKER_TMP_SIZE"
	cpuKey     = "JOBS_DOCKER_CPU_MILLIS"
	pidsKey    = "JOBS_DOCKER_PIDS_LIMIT"
)

func dockerEnv() map[string]string {
	env := validEnv()
	env[runnerKey] = "docker"
	env[stateKey] = statePath
	env[imageKey] = "sha256:" + strings.Repeat("a", 64)
	env[networkKey] = "renovate-egress"
	return env
}

func TestDockerImage(t *testing.T) {
	t.Parallel()
	env := dockerEnv()
	id := env[imageKey]
	for _, ref := range []string{"ghcr.io/example-org/worker@", "localhost/worker:1.0@", "registry:5000/example-org/worker@"} {
		env[imageKey] = ref + id
		if _, err := load(env); err != nil {
			t.Errorf("%q: %v", ref, err)
		}
	}
	for _, ref := range []string{
		"", id[:len(id)-1], id + "0", strings.ToUpper(id), "worker:latest", "registry.example/worker",
		"worker@" + id, "example-org/worker@" + id, "https://registry.example/worker@" + id,
		"registry.example/../worker@" + id, "registry.example/worker@" + id + "?tag",
	} {
		env[imageKey] = ref
		if _, err := load(env); err == nil {
			t.Errorf("accepted invalid image %q", ref)
		}
	}
}

func TestDockerValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ key, value string }{
		{runnerKey, "local"}, {stateKey, "relative"}, {deadlineKey, "0s"},
		{"JOBS_TEMPLATE", "other.yaml"}, {socketKey, "tcp://localhost"},
		{socketKey, "/run/../docker.sock"},
		{networkKey, ""}, {networkKey, "host"}, {networkKey, "bridge"},
		{networkKey, "default"}, {networkKey, "none"}, {networkKey, "container:shared"},
		{networkKey, "bad/name"},
		{memoryKey, "0Gi"}, {memoryKey, "8589934595Gi"},
		{tmpKey, "1GB"}, {tmpKey, "-1Mi"}, {tmpKey, "+1Mi"},
		{tmpKey, "12Gi"}, {tmpKey, "13000Mi"},
		{cpuKey, "-1"}, {cpuKey, "9223372036854775807"}, {pidsKey, "-1"},
	} {
		env := dockerEnv()
		env[tc.key] = tc.value
		if _, err := load(env); err == nil {
			t.Errorf("accepted %s=%q", tc.key, tc.value)
		}
	}
	env := validEnv()
	env[networkKey] = "renovate-egress"
	if _, err := load(env); err == nil {
		t.Error("Kubernetes accepted Docker settings")
	}
}

func TestDockerRunner(t *testing.T) {
	t.Parallel()
	env := dockerEnv()
	cfg, err := load(env)
	if err != nil {
		t.Fatal(err)
	}
	d := cfg.Jobs.Docker
	want := config.Docker{Socket: "/var/run/docker.sock", Image: env[imageKey], Network: env[networkKey], Memory: "12Gi", TmpSize: "2Gi"}
	if cfg.Jobs.Runner != config.RunnerDocker || d != want || d.MemoryBytes() != 12<<30 || d.TmpBytes() != 2<<30 {
		t.Fatalf("Docker defaults: %+v", d)
	}
	env[socketKey], env[memoryKey], env[tmpKey] = "/run/engine.sock", "4096Mi", "512Mi"
	env[cpuKey], env[pidsKey] = "1250", "512"
	cfg, err = load(env)
	if err != nil {
		t.Fatal(err)
	}
	d = cfg.Jobs.Docker
	if d.Socket != env[socketKey] || d.MemoryBytes() != 4<<30 || d.TmpBytes() != 512<<20 || d.CPUMillis != 1250 || d.PidsLimit != 512 {
		t.Errorf("Docker overrides: %+v", d)
	}
}
