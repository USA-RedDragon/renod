package cmd_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/spf13/cobra"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	offlineAPI      = "http://127.0.0.1:1"
	jobsTemplateEnv = "JOBS_TEMPLATE"
	fixtureRepo     = "example-org/app"
	jobsPath        = "/apis/batch/v1/namespaces/renovate/jobs"
	emptyJobs       = `{"apiVersion":"batch/v1","kind":"JobList","items":[]}`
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
		"GITHUB_ENDPOINT":       offlineAPI,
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
		jobsTemplateEnv: fileFixture(t, "job.yaml", `apiVersion: batch/v1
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

const leasePath = "/apis/coordination.k8s.io/v1/namespaces/renovate/leases/renovate-server"
const heldLease = `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"renovate-server"},"spec":{"holderIdentity":"alice","leaseDurationSeconds":15}}`

func fixtureKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
}

func serverCommand(t *testing.T, endpoint string) (*cobra.Command, net.Listener) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	root := command(t, endpoint, map[string]string{
		"GITHUB_ENDPOINT":    endpoint,
		"SCHEDULE_ENABLED":   "true",
		"HTTP_BIND":          host,
		"HTTP_PORT":          port,
		"GITHUB_PRIVATE_KEY": fixtureKey(t),
	})
	return root, listener
}

func providerSecret(t *testing.T, w http.ResponseWriter, r *http.Request, endpoint string) bool {
	t.Helper()
	if r.URL.Path != "/api/v1/namespaces/renovate/secrets/renovate-server-provider" {
		return false
	}
	writeBinding(t, w, vcs.NewBinding(github.Platform(endpoint), "1", true))
	return true
}

func writeBinding(t *testing.T, w http.ResponseWriter, b vcs.Binding) {
	t.Helper()
	immutable := true
	s := corev1.Secret{TypeMeta: metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"}, ObjectMeta: metav1.ObjectMeta{Name: "renovate-server-provider", Labels: map[string]string{"app.kubernetes.io/managed-by": "renovate-server"}}, Immutable: &immutable, Data: map[string][]byte{"instance": []byte(b.Instance), "principal": []byte(b.Principal)}}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(s); err != nil {
		t.Error(err)
	}
}

func TestRootReportsListenFailure(t *testing.T) {
	t.Parallel()
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if providerSecret(t, w, r, "http://"+r.Host) {
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == leasePath {
			writeJobResponse(t, w, heldLease)
			return
		}
		if r.Method != http.MethodGet || r.URL.Path != jobsPath {
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		writeJobResponse(t, w, emptyJobs)
	}))
	defer kube.Close()
	root, listener := serverCommand(t, kube.URL)
	defer listener.Close()
	if err := root.Execute(); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("command error = %v, want address already in use", err)
	}
}

func TestStandbyServesWithoutDispatching(t *testing.T) {
	t.Parallel()
	var elections, passes, sweeps, bindings atomic.Int32
	var available atomic.Bool
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/renovate-server-provider") {
			bindings.Add(1)
			if !available.Load() {
				http.Error(w, "temporary", http.StatusServiceUnavailable)
				return
			}
		}
		if providerSecret(t, w, r, "http://"+r.Host) {
			return
		}
		switch r.URL.Path {
		case leasePath:
			elections.Add(1)
			writeJobResponse(t, w, heldLease)
		case jobsPath:
			if r.URL.Query().Get("limit") != "1" {
				passes.Add(1)
			}
			writeJobResponse(t, w, emptyJobs)
		case "/app/installations":
			sweeps.Add(1)
			writeJobResponse(t, w, "[]")
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer kube.Close()
	root, listener := serverCommand(t, kube.URL)
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(root.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- root.ExecuteContext(ctx) }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	var scrape string
	for range ticker.C {
		if ctx.Err() != nil {
			t.Error("standby did not become ready and join election")
			break
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		_ = resp.Body.Close()
		if !available.Load() && bindings.Load() > 0 {
			if resp.StatusCode != http.StatusServiceUnavailable || elections.Load() != 0 {
				t.Error("served before binding")
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/webhook", nil)
			if err != nil {
				t.Fatal(err)
			}
			hook, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = hook.Body.Close()
			if hook.StatusCode != http.StatusServiceUnavailable {
				t.Error("hook admitted before binding")
			}
			available.Store(true)
		}
		if resp.StatusCode == http.StatusOK && elections.Load() > 0 {
			scrape = scrapeMetrics(ctx, t, addr)
			break
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if passes.Load() != 0 || sweeps.Load() != 0 {
		t.Errorf("standby ran %d passes and %d sweeps", passes.Load(), sweeps.Load())
	}
	want := map[string]float64{
		`renovate_server_kubernetes_api_requests_total{outcome="success",resource="jobs",verb="list"}`:  1,
		`renovate_server_kubernetes_api_requests_total{outcome="success",resource="leases",verb="get"}`: 1,
		`renovate_server_kubernetes_client_throttle_duration_seconds_count`:                             2,
	}
	for metric, minimum := range want {
		var count float64
		if _, err := fmt.Sscanf(scrapeMetricLine(scrape, metric), "%f", &count); err != nil || count < minimum {
			t.Errorf("scrape metric %s = %g, want at least %g observations", metric, count, minimum)
		}
	}
}

func scrapeMetricLine(scrape, metric string) string {
	for line := range strings.SplitSeq(scrape, "\n") {
		if value, found := strings.CutPrefix(line, metric+" "); found {
			return value
		}
	}
	return ""
}

func scrapeMetrics(ctx context.Context, t *testing.T, addr string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape HTTP status = %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestRunQueuesManualJob(t *testing.T) {
	t.Parallel()
	created := make(chan *batchv1.Job, 1)
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if providerSecret(t, w, r, offlineAPI) {
			return
		}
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
		if job.Labels["renovate-server/instance"] == "" {
			t.Error("unbound manual job")
		}
		if job.Spec.Suspend == nil || !*job.Spec.Suspend {
			t.Error("manually queued Job is not suspended")
		}
		found := false
		env := map[string]string{}
		for _, container := range job.Spec.Template.Spec.Containers {
			for _, variable := range container.Env {
				env[variable.Name] = variable.Value
				if variable.Name == "RENOVATE_REPOSITORIES" && variable.Value == fixtureRepo {
					found = true
				}
			}
		}
		if env["RENOVATE_PLATFORM"] != "github" || env["RENOVATE_ENDPOINT"] != offlineAPI || job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 3600 {
			t.Error("manual Job lost platform, endpoint or deadline")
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

func TestForeignBindingStopsBeforeElection(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if providerSecret(t, w, r, "https://other.example.com") {
			attempts.Add(1)
			return
		}
		t.Errorf("request before binding: %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	defer kube.Close()
	root, listener := serverCommand(t, kube.URL)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := root.Execute(); !errors.Is(err, kubernetes.ErrForeign) || attempts.Load() != 1 {
		t.Fatalf("expected permanent refusal after one attempt, got %v (%d)", err, attempts.Load())
	}
}
