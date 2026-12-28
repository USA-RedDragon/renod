package cmd_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgejo"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitea"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
)

type parallelCleanup struct {
	job.Runner
	started chan string
	release chan struct{}
}

func (r *parallelCleanup) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	r.started <- run.Name
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.release:
		return r.Runner.Cleanup(ctx, run, deadline)
	}
}

func TestSharedTokenCleanup(t *testing.T) {
	t.Parallel()
	for _, protocol := range []forgeapi.Protocol{gitea.Protocol(), forgejo.Protocol()} {
		t.Run(protocol.Name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const endpoint = "https://git.example.com"
				const shared = "shared-fixture"
				repos := []string{"example-org/one", "example-org/two"}
				platform := protocol.Platform(endpoint)
				client := protocol.New(endpoint, shared, "", filter.NewWithNames(repos, false, protocol.Names()), &http.Client{Transport: releaseMetricsTransport(func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "token "+shared {
						t.Errorf("unexpected credential operation %s", r.Method)
					}
					repo := strings.TrimPrefix(r.URL.Path, "/api/v1/repos/")
					body := fmt.Sprintf(`{"id":1,"full_name":%q,"clone_url":%q,"fork":false,"has_pull_requests":true,"permissions":{"pull":true,"push":true}}`, repo, endpoint+"/"+repo+".git")
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
				})})
				exerciseSharedCleanup(t, repos, platform, protocol.Names(), "1", shared, client)
			})
		})
	}
	t.Run(gitlab.Name, func(t *testing.T) {
		t.Parallel()
		repos := []string{"example-org/team/one", "example-org/team/two"}
		api := newSharedGitLabFixture(t, repos)
		platform, err := gitlab.Platform(api.URL + sharedGitLabAPI)
		if err != nil {
			t.Fatal(err)
		}
		client, err := gitlab.New(gitlab.Options{
			Endpoint: platform.Endpoint, Token: gitLabWorkerToken, CAFile: forgeCA(t, api.Server),
		})
		if err != nil {
			t.Fatal(err)
		}
		id, err := client.Principal(t.Context())
		if err != nil || id != 42 {
			t.Fatalf("GitLab principal = %d, %v; want 42", id, err)
		}
		exerciseSharedCleanup(t, repos, platform, gitlab.Names(), "42", gitLabWorkerToken, client)
		if got := api.projectReads.Load(); got != 3 {
			t.Errorf("authenticated GitLab project lookups = %d, want two launches and one post-cleanup lookup", got)
		}
	})
}

type sharedCleanupClient interface {
	vcs.Credentials
	vcs.CredentialCleanup
}

func exerciseSharedCleanup(t *testing.T, repos []string, platform vcs.Platform, names vcs.Names, principal, shared string, client sharedCleanupClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	kube := fake.NewClientset()
	tmpl, err := kubernetes.LoadTemplate("../job.example.yaml", platform)
	if err != nil {
		t.Fatal(err)
	}
	jobs := kube.BatchV1().Jobs(failoverNS)
	secrets := kube.CoreV1().Secrets(failoverNS)
	r := kubernetes.New(jobs, jobs, secrets, kube.CoordinationV1().Leases(failoverNS), tmpl, client)
	if err = r.Bind(ctx, vcs.NewBinding(platform, principal, false), names); err != nil {
		t.Fatal(err)
	}
	gate := &parallelCleanup{Runner: r, started: make(chan string, 2), release: make(chan struct{})}
	q := job.NewWithValidation(gate, client, 2, metrics.New(prometheus.NewRegistry()), names.Valid)
	for _, repo := range repos {
		if _, err = q.Enqueue(ctx, repo, queue.TriggerSchedule); err != nil {
			t.Fatal(err)
		}
	}
	list, err := jobs.List(ctx, metav1.ListOptions{})
	if err != nil || len(list.Items) != 2 {
		t.Fatal("expected two jobs")
	}
	for i := range list.Items {
		j := &list.Items[i]
		j.UID = types.UID(j.Name)
		if _, err = jobs.Update(ctx, j, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err = q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	for _, j := range list.Items {
		current, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		current.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: "True"}}
		if _, err = jobs.UpdateStatus(ctx, current, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		s, err := secrets.Get(ctx, j.Name, metav1.GetOptions{})
		if err != nil || string(s.Data["token"]) != shared {
			t.Fatal("missing shared credential")
		}
	}
	done := make(chan error, 1)
	go func() { done <- q.Reconcile(ctx) }()
	started := make(map[string]bool, len(list.Items))
	for range list.Items {
		select {
		case name := <-gate.started:
			started[name] = true
		case err := <-done:
			t.Fatalf("reconcile ended before both cleanups reached the gate: %v", err)
		case <-ctx.Done():
			<-done
			t.Fatal("cleanups did not overlap")
		}
	}
	for _, j := range list.Items {
		if !started[j.Name] {
			t.Errorf("cleanup did not reach the gate for %s", j.Name)
		}
	}
	close(gate.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	remaining, err := secrets.List(ctx, metav1.ListOptions{})
	if err != nil || len(remaining.Items) != 1 || remaining.Items[0].Name != "renovate-server-provider" {
		t.Fatal("expected only the binding Secret after parallel cleanup")
	}
	if cred, err := client.Acquire(ctx, repos[0]); err != nil || cred != (vcs.Credential{Value: shared}) {
		t.Fatal("shared token not reusable")
	}
}
func TestGitLabNestedRetryUsesSharedToken(t *testing.T) {
	t.Parallel()
	const repo = "example-org/Platform/Tools/Retry"
	api := newSharedGitLabFixture(t, []string{repo})
	platform, err := gitlab.Platform(api.URL + sharedGitLabAPI)
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := gitlab.New(gitlab.Options{Endpoint: platform.Endpoint, Token: gitLabWorkerToken, CAFile: forgeCA(t, api.Server)})
	if err != nil {
		t.Fatal(err)
	}
	tmpl, err := kubernetes.LoadTemplate("../job.example.yaml", platform)
	if err != nil {
		t.Fatal(err)
	}
	kube := fake.NewClientset()
	jobs := kube.BatchV1().Jobs(failoverNS)
	secrets := kube.CoreV1().Secrets(failoverNS)
	kube.PrependReactor("create", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		req, ok := a.(clienttesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		if j, ok := req.GetObject().(*batchv1.Job); ok {
			j.UID = types.UID(j.Name)
		}
		return false, nil, nil
	})
	r := kubernetes.New(jobs, jobs, secrets, kube.CoordinationV1().Leases(failoverNS), tmpl, issuer)
	ctx := t.Context()
	names := gitlab.Names()
	if err := r.Bind(ctx, vcs.NewBinding(platform, "42", false), names); err != nil {
		t.Fatal(err)
	}
	q := job.NewWithValidation(r, issuer, 1, metrics.New(prometheus.NewRegistry()), names.Valid)
	if _, err := q.Enqueue(ctx, repo, queue.TriggerManual); err != nil {
		t.Fatal(err)
	}
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	initial, err := jobs.List(ctx, metav1.ListOptions{})
	if err != nil || len(initial.Items) != 1 {
		t.Fatalf("expected one initial Job: %v", err)
	}
	old := &initial.Items[0]
	assertSharedRetryToken(t, secrets, old.Name)
	old.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "PodFailurePolicy", LastTransitionTime: metav1.Now()}}
	if _, err := jobs.UpdateStatus(ctx, old, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	retry := findWaitingSharedRetry(t, r, repo)
	if _, err := secrets.Get(ctx, old.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("finished Job Secret was not removed: %v", err)
	}
	if _, err := secrets.Get(ctx, retry.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("cooling retry already has a Secret: %v", err)
	}
	if outcome, err := q.Enqueue(ctx, repo, queue.TriggerWebhook); err != nil || outcome != queue.AlreadyQueued {
		t.Fatalf("expected to promote %s, got %s: %v", retry.Name, outcome, err)
	}
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	assertSharedRetryToken(t, secrets, retry.Name)
	j, err := jobs.Get(ctx, retry.Name, metav1.GetOptions{})
	if err != nil || string(j.UID) != retry.ID || *j.Spec.Suspend {
		t.Fatalf("promotion did not start the same nested retry: %v", err)
	}
	j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	if _, err := jobs.UpdateStatus(ctx, j, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := q.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	remaining, err := secrets.List(ctx, metav1.ListOptions{})
	if err != nil || len(remaining.Items) != 1 {
		t.Fatalf("expected only the binding Secret: %v", err)
	}
	if got := api.projectReads.Load(); got != 2 {
		t.Errorf("GitLab project reads = %d, want one for each launch", got)
	}
}

func assertSharedRetryToken(t *testing.T, secrets coreclient.SecretInterface, name string) {
	t.Helper()
	s, err := secrets.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil || string(s.Data["token"]) != gitLabWorkerToken {
		t.Fatalf("Job %s did not obtain the shared credential: %v", name, err)
	}
}
func findWaitingSharedRetry(t *testing.T, r job.Runner, repo string) job.Run {
	t.Helper()
	runs, err := r.List(t.Context())
	if err != nil || len(runs) != 2 {
		t.Fatalf("expected an initial Job and a retry of %s: %v", repo, err)
	}
	var retry job.Run
	for _, run := range runs {
		if run.Trigger == queue.TriggerRetry {
			retry = run
		}
	}
	if retry.Repository != repo || retry.State != queue.Waiting || !retry.NotBefore.After(time.Now()) || retry.RetryCount != 1 {
		t.Fatalf("retry lost the nested repository or cooldown: %v", retry)
	}
	return retry
}
