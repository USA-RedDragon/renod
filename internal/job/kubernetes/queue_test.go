package kubernetes_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const (
	namespace      = "renovate"
	repoAnnotation = "renovate-server/repository"
)

type tokens struct {
	mu        sync.Mutex
	errs      map[string]error
	minted    []string
	revoked   []string
	revokeErr error
}

func (s *tokens) Acquire(_ context.Context, name string) (vcs.Credential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.minted = append(s.minted, name)
	if err := s.errs[name]; err != nil {
		return vcs.Credential{}, err
	}
	return vcs.Credential{Value: "token-of-" + name, ExpiresBy: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}, nil
}

func (s *tokens) Release(_ context.Context, token vcs.Credential) error {
	if expires, err := time.Parse(time.RFC3339Nano, token.ExpiresBy); err == nil && !time.Now().Before(expires) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revoked = append(s.revoked, token.Value)
	return s.revokeErr
}

func (s *tokens) Discard(ctx context.Context, token vcs.Credential) {
	_ = s.Release(ctx, token)
}

type env struct {
	t        *testing.T
	client   *fake.Clientset
	runner   *kubernetes.Runner
	queue    *job.Controller
	tokens   *tokens
	metrics  *metrics.Metrics
	registry *prometheus.Registry
}

func newEnv(t *testing.T, concurrency int) *env {
	t.Helper()
	tmpl, err := kubernetes.ParseTemplate([]byte(manifest), testPlatform())
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewClientset()
	var mu sync.Mutex
	next := 0
	client.PrependReactor("create", "jobs", func(action clienttesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(clienttesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		job, ok := create.GetObject().(*batchv1.Job)
		if !ok {
			return false, nil, nil
		}
		mu.Lock()
		defer mu.Unlock()
		next++
		job.UID = types.UID(fmt.Sprintf("uid-%d", next))
		return false, nil, nil
	})
	registry := prometheus.NewRegistry()
	e := &env{t: t, client: client, tokens: &tokens{errs: map[string]error{}}, metrics: metrics.New(registry), registry: registry}
	e.runner = kubernetes.New(client.BatchV1().Jobs(namespace), client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), client.CoordinationV1().Leases(namespace), tmpl, e.tokens)
	e.queue = job.New(e.runner, e.tokens, concurrency, e.metrics)
	return e
}

func (e *env) enqueue(repo string, trigger queue.Trigger, want queue.Outcome) {
	e.t.Helper()
	got, err := e.queue.Enqueue(e.t.Context(), repo, trigger)
	if err != nil || got != want {
		e.t.Fatalf("Enqueue(%s) = %q, %v, want %q", repo, got, err, want)
	}
}

func (e *env) jobs(repo string) []batchv1.Job {
	e.t.Helper()
	list, err := e.client.BatchV1().Jobs(namespace).List(e.t.Context(), metav1.ListOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	var out []batchv1.Job
	for _, job := range list.Items {
		if job.Annotations[repoAnnotation] == repo {
			out = append(out, job)
		}
	}
	return out
}

func TestCheckAPI(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	if err := e.runner.CheckAPI(t.Context()); err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("unavailable")
	e.client.PrependReactor("list", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != namespace {
			t.Error("checked the wrong namespace")
		}
		return true, nil, unavailable
	})
	if err := e.runner.CheckAPI(t.Context()); !errors.Is(err, unavailable) {
		t.Errorf("check after outage = %v", err)
	}
}

func TestConcurrentEnqueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if _, err := e.queue.Enqueue(t.Context(), "example-org/app", queue.TriggerWebhook); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := len(e.jobs("example-org/app")); got != 1 {
		t.Errorf("%d Jobs, want 1", got)
	}
}

func TestInvalidRepository(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	for _, name := range []string{"", "app", "a/b,c/d", "a/b/c", "a/b\n"} {
		if _, err := e.queue.Enqueue(t.Context(), name, queue.TriggerManual); !errors.Is(err, job.ErrInvalidRepository) {
			t.Errorf("Enqueue(%q) = %v", name, err)
		}
	}
}
