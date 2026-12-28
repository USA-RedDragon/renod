package config

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	RunnerKubernetes = "kubernetes"
	RunnerLocal      = "local"
	RunnerDocker     = "docker"
)

func (j Jobs) validate() error {
	defaults := Docker{Socket: "/var/run/docker.sock", Memory: "12Gi", TmpSize: "2Gi"}
	if j.Runner != RunnerDocker && j.Docker != defaults && j.Docker != (Docker{}) {
		return errors.New("jobs.docker settings require jobs.runner=docker")
	}
	switch j.Runner {
	case RunnerKubernetes:
		if j.RetryOnRateLimit {
			return errors.New("jobs.retry-on-rate-limit requires jobs.runner=local or docker; for Kubernetes, use the renod/retry-on-rate-limit Job template annotation")
		}
		if j.hasHostSettings() {
			return errors.New("host worker settings require jobs.runner=local or docker")
		}
		return nil
	case RunnerLocal, RunnerDocker:
		if err := j.validateHost(); err != nil {
			return err
		}
		if j.Runner == RunnerDocker {
			return j.Docker.validate()
		}
		return nil
	default:
		return errors.New("jobs.runner must be kubernetes, local or docker")
	}
}

func (j Jobs) hasHostSettings() bool {
	return j.StateDir != "" || j.Deadline != nil || j.Retention != 0 || len(j.Env) > 0 || j.WorkerConfig != "" || !slices.Equal(j.Command, []string{"renovate"})
}

func (j Jobs) validateHost() error {
	if j.Template != "job.yaml" {
		return errors.New("jobs.template is a Kubernetes setting")
	}
	if !filepath.IsAbs(j.StateDir) || filepath.Clean(j.StateDir) != j.StateDir {
		return errors.New("jobs.state-dir must be a clean absolute path")
	}
	if j.Deadline != nil && (*j.Deadline <= 0 || *j.Deadline > time.Hour) {
		return errors.New("jobs.deadline must be positive and no longer than one hour")
	}
	if j.Retention < 0 {
		return errors.New("jobs.retention must not be negative")
	}
	if len(j.Command) == 0 || j.Command[0] != "renovate" && !filepath.IsAbs(j.Command[0]) || slices.ContainsFunc(j.Command, hasNUL) {
		return errors.New("jobs.command requires renovate or an absolute executable with valid arguments")
	}
	if j.WorkerConfig != "" && !filepath.IsAbs(j.WorkerConfig) {
		return errors.New("jobs.worker-config must be absolute")
	}
	for key, value := range j.Env {
		if !slices.Contains([]string{"LOG_LEVEL", "LOG_FORMAT", "RENOVATE_DRY_RUN", "RENOVATE_BINARY_SOURCE"}, key) || hasNUL(value) {
			return errors.New("invalid or disallowed jobs.env entry")
		}
	}
	return nil
}

func hasNUL(s string) bool { return strings.ContainsRune(s, 0) }
