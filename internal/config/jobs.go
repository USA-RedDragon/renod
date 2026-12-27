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
)

func (j Jobs) validate() error {
	switch j.Runner {
	case RunnerKubernetes:
		if j.StateDir != "" || j.Deadline != nil || j.Retention != 0 || len(j.Env) > 0 || j.WorkerConfig != "" || !slices.Equal(j.Command, []string{"renovate"}) {
			return errors.New("local worker settings require jobs.runner=local")
		}
		return nil
	case RunnerLocal:
		return j.validateLocal()
	default:
		return errors.New("jobs.runner must be kubernetes or local")
	}
}

func (j Jobs) validateLocal() error {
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
