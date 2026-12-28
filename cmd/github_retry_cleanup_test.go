package cmd_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/kubernetes"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
	"github.com/USA-RedDragon/renod/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestGitHubRateLimitedRevocationKeepsRetry(t *testing.T) {
	t.Parallel()
	const repo = "example-org/retry"
	var mints, releases atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/"+repo+"/installation", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"id":7}`)
	})
	mux.HandleFunc("POST /app/installations/7/access_tokens", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"token":"example-grant-%d"}`, mints.Add(1))
	})
	mux.HandleFunc("DELETE /installation/token", func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer example-grant-1" {
			t.Error("revocation used a different credential")
		}
		if releases.Add(1) == 1 {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = fmt.Fprint(w, `{"message":"You have exceeded a secondary rate limit."}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	api := httptest.NewServer(mux)
	t.Cleanup(api.Close)
	platform := github.Platform(api.URL)
	tmpl, err := kubernetes.LoadTemplate("../job.example.yaml", platform)
	if err != nil {
		t.Fatal(err)
	}
	kube := fake.NewClientset()
	kube.PrependReactor("create", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if create, ok := a.(clienttesting.CreateAction); ok {
			if j, ok := create.GetObject().(*batchv1.Job); ok {
				j.UID = types.UID(j.Name)
			}
		}
		return false, nil, nil
	})
	jobs := kube.BatchV1().Jobs(failoverNS)
	secrets := kube.CoreV1().Secrets(failoverNS)
	ctx := t.Context()
	key := fixtureKey(t)
	open := func() (*kubernetes.Runner, *job.Controller) {
		t.Helper()
		gh, err := github.New(api.URL, 1, key, api.Client())
		if err != nil {
			t.Fatal(err)
		}
		r := kubernetes.New(jobs, jobs, secrets, kube.CoordinationV1().Leases(failoverNS), tmpl, gh)
		names := github.Names()
		if err := r.Bind(ctx, vcs.NewBinding(platform, "1", false), names); err != nil {
			t.Fatal(err)
		}
		return r, job.NewWithValidation(r, gh, 1, metrics.New(prometheus.NewRegistry()), names.Valid)
	}
	r, q := open()
	if _, err := q.Enqueue(ctx, repo, queue.TriggerManual); err != nil {
		t.Fatal(err)
	}
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	initial, err := jobs.List(ctx, metav1.ListOptions{})
	if err != nil || len(initial.Items) != 1 || mints.Load() != 1 {
		t.Fatalf("expected one initial Job and one mint: %v", err)
	}
	old := &initial.Items[0]
	old.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "PodFailurePolicy", LastTransitionTime: metav1.Now()}}
	if _, err := jobs.UpdateStatus(ctx, old, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	var limited *github.StatusError
	if err := q.Reconcile(ctx); !errors.As(err, &limited) || limited.Status != http.StatusTooManyRequests || releases.Load() != 1 {
		t.Fatalf("expected the real GitHub client to observe rate-limited revocation: %v", err)
	}
	retry := findWaitingSharedRetry(t, r, repo)
	if _, err := secrets.Get(ctx, old.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("deferred credential was not retained: %v", err)
	}
	if _, err := secrets.Get(ctx, retry.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("cooling retry already has a credential: %v", err)
	}
	r, q = open()
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if waiting := findWaitingSharedRetry(t, r, repo); waiting.ID != retry.ID || !waiting.NotBefore.Equal(retry.NotBefore) || releases.Load() != 2 || mints.Load() != 1 {
		t.Fatal("new controller did not preserve the single waiting retry during cleanup")
	}
	if _, err := secrets.Get(ctx, old.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("new controller did not remove the reclaimed credential: %v", err)
	}
}
