package cmd_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/spf13/cobra"
	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	fixtureRepo = "example-org/app"
	jobsPath    = "/apis/batch/v1/namespaces/renovate/jobs"
	emptyJobs   = `{"apiVersion":"batch/v1","kind":"JobList","items":[]}`
)

func fileFixture(t *testing.T, name, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func command(t *testing.T, kubernetesURL string, values map[string]string, args ...string) *cobra.Command {
	t.Helper()
	env := map[string]string{
		"GITHUB_ENDPOINT":       "http://127.0.0.1:1",
		"GITHUB_APP_ID":         "1",
		"GITHUB_PRIVATE_KEY":    "fixture-unused-key",
		"GITHUB_WEBHOOK_SECRET": "fixture-secret",
		"REPOSITORIES":          fixtureRepo,
		"SCHEDULE_ENABLED":      "false",
		"KUBERNETES_NAMESPACE":  "renovate",
		"KUBERNETES_KUBECONFIG": fileFixture(t, "kubeconfig", fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: %s
contexts:
- name: local
  context:
    cluster: local
current-context: local
`, kubernetesURL)),
		"JOBS_TEMPLATE": fileFixture(t, "job.yaml", `apiVersion: batch/v1
kind: Job
spec:
  template:
    spec:
      containers:
      - name: renovate
        image: example.org/renovate:latest
`),
	}
	for key, value := range values {
		env[key] = value
	}
	c := configulator.New(config.ConfigSchema()).
		WithEnvironmentVariables(&configulator.EnvironmentVariableOptions{Separator: "_"}).
		WithEnviron(func(key string) (string, bool) { value, ok := env[key]; return value, ok })
	root := cmd.NewCommand("test", "test")
	root.SetArgs(args)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	root.SetContext(c.WithContext(ctx))
	return root
}

func writeJobResponse(t *testing.T, w http.ResponseWriter, payload string) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if _, err := fmt.Fprint(w, payload); err != nil {
		t.Error(err)
	}
}

func TestRootReportsListenFailure(t *testing.T) {
	t.Parallel()
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != jobsPath {
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		writeJobResponse(t, w, emptyJobs)
	}))
	defer kube.Close()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	root := command(t, kube.URL, map[string]string{
		"HTTP_BIND":          host,
		"HTTP_PORT":          port,
		"GITHUB_PRIVATE_KEY": string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
	})
	if err := root.Execute(); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("command error = %v, want address already in use", err)
	}
}

func TestRunQueuesManualJob(t *testing.T) {
	t.Parallel()
	created := make(chan *batchv1.Job, 1)
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == jobsPath {
			switch r.Method {
			case http.MethodGet:
				writeJobResponse(t, w, emptyJobs)
				return
			case http.MethodPost:
				job, err := readJob(r.Body)
				if err != nil {
					t.Error(err)
					http.Error(w, "invalid Job", http.StatusBadRequest)
					return
				}
				select {
				case created <- job:
				default:
					t.Error("more than one Job created")
				}
				writeJobResponse(t, w, `{"apiVersion":"batch/v1","kind":"Job"}`)
				return
			}
		}
		t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	defer kube.Close()
	root := command(t, kube.URL, nil, "run", fixtureRepo)
	var out bytes.Buffer
	root.SetOut(&out)
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); got != fixtureRepo+": queued" {
		t.Errorf("command output = %q, want queued result for %s", got, fixtureRepo)
	}
	select {
	case job := <-created:
		if job.Spec.Suspend == nil || !*job.Spec.Suspend {
			t.Error("manually queued Job is not suspended")
		}
		found := false
		for _, container := range job.Spec.Template.Spec.Containers {
			for _, variable := range container.Env {
				if variable.Name == "RENOVATE_REPOSITORIES" && variable.Value == fixtureRepo {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("no Renovate repository %q in created Job", fixtureRepo)
		}
	default:
		t.Error("no Job created")
	}
}

func readJob(body io.Reader) (*batchv1.Job, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	job := &batchv1.Job{}
	if _, _, err := scheme.Codecs.UniversalDeserializer().Decode(data, nil, job); err != nil {
		return nil, err
	}
	return job, nil
}
