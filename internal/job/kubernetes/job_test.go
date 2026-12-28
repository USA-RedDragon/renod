package kubernetes_test

import (
	"errors"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	corev1 "k8s.io/api/core/v1"
)

const manifest = `
apiVersion: batch/v1
kind: Job
metadata:
  labels:
    team: example
spec:
  template:
    spec:
      containers:
        - name: renovate
          image: renovate:test
          env:
            - name: LOG_LEVEL
              value: debug
            - name: RENOVATE_TOKEN
              value: from-the-template
`

func TestParseTemplateErrors(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"not YAML":      "{",
		"other kind":    strings.Replace(manifest, "kind: Job", "kind: Pod", 1),
		"unknown field": strings.Replace(manifest, "spec:", "spce:", 1),
		"no container":  strings.Replace(manifest, "name: renovate", "name: other", 1),
		"no image":      strings.Replace(manifest, "image: renovate:test", "image: ''", 1),
	}
	for name, text := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := kubernetes.ParseTemplate([]byte(text), testPlatform()); !errors.Is(err, kubernetes.ErrInvalidTemplate) {
				t.Errorf("got %v, want ErrInvalidTemplate", err)
			}
		})
	}
}

func TestExampleTemplate(t *testing.T) {
	t.Parallel()
	const repo = "example-org/app"
	data, err := os.ReadFile("../../../job.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, 1)
	e.restart(string(data), 1)
	e.enqueue(repo, queue.TriggerManual, queue.Queued)
	j := e.jobs(repo)[0]
	vars := j.Spec.Template.Spec.Containers[0].Env
	if !slices.ContainsFunc(vars, func(v corev1.EnvVar) bool {
		return v.Name == "RENOVATE_EXIT_CODE_FOR_ERRORS" && v.Value == strconv.FormatBool(true)
	}) {
		t.Error("example template does not make Renovate return failures for repository aborts")
	}
	e.reconcile()
	e.failWithReason(repo, policyReason)
	e.reconcile()
	_ = e.retryTime(repo)
}

func TestLegacyTemplateDoesNotOptIn(t *testing.T) {
	t.Parallel()
	const repo = "example-org/app"
	e := newEnv(t, 1)
	e.enqueue(repo, queue.TriggerManual, queue.Queued)
	j := e.jobs(repo)[0]
	if j.Spec.PodFailurePolicy != nil || slices.ContainsFunc(j.Spec.Template.Spec.Containers[0].Env, func(v corev1.EnvVar) bool {
		return v.Name == "RENOVATE_EXIT_CODE_FOR_ERRORS"
	}) {
		t.Error("legacy template was opted into error-specific exits")
	}
}

func testPlatform() vcs.Platform {
	return vcs.Platform{Name: "example", Endpoint: "https://api.example.org", Deadline: time.Hour}
}
