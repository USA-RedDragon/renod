package kubernetes_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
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
	if _, err := kubernetes.LoadTemplate("../../../job.example.yaml", testPlatform()); err != nil {
		t.Error(err)
	}
}

func testPlatform() vcs.Platform {
	return vcs.Platform{Name: "example", Endpoint: "https://api.example.org", Deadline: time.Hour}
}
