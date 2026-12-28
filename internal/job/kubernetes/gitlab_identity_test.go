package kubernetes_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const (
	gitlabEndpoint = "https://gitlab.example.com/api/v4/"
	gitlabNested   = "example-org/Platform/Tools/App"
	gitlabSibling  = "example-org/Platform/Services/App"
)

func bindGitLab(e *env, endpoint string) (*kubernetes.Runner, error) {
	e.t.Helper()
	p := vcs.Platform{Name: "gitlab", Endpoint: endpoint}
	tmpl, err := kubernetes.ParseTemplate([]byte(manifest), p)
	if err != nil {
		e.t.Fatal(err)
	}
	jobs := e.client.BatchV1().Jobs(namespace)
	r := kubernetes.New(jobs, jobs, e.client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), tmpl, e.tokens)
	return r, r.Bind(e.t.Context(), vcs.NewBinding(p, "1", false), vcs.Names{Valid: gitLabFixtureName, Canonical: strings.ToLower})
}

func gitLabFixtureName(name string) bool {
	return strings.EqualFold(name, gitlabNested) || strings.EqualFold(name, gitlabSibling)
}

func gitlabEnv(t *testing.T) *env {
	t.Helper()
	e := newFenceEnv(t, 1)
	r, err := bindGitLab(e, gitlabEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	e.runner = r
	e.queue = job.NewWithValidation(r, e.tokens, 1, e.metrics, gitLabFixtureName)
	return e
}

func TestGitLabNestedQueueBinding(t *testing.T) {
	t.Parallel()
	e := gitlabEnv(t)
	e.enqueue(gitlabNested, queue.TriggerSchedule, queue.Queued)
	ctx := t.Context()
	const binding = "renovate-server-provider"
	if err := e.client.CoreV1().Secrets(namespace).Delete(ctx, binding, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	e.client.ClearActions()
	if _, err := bindGitLab(e, "https://other.example.com/api/v4/"); !errors.Is(err, kubernetes.ErrForeign) {
		t.Fatalf("different endpoint was not rejected by the existing Job: %v", err)
	}
	r, err := bindGitLab(e, gitlabEndpoint)
	if err != nil {
		t.Fatalf("same GitLab instance could not restore its binding: %v", err)
	}
	for _, a := range e.client.Actions() {
		const leases = "leases"
		if a.GetResource().Resource == leases || (a.GetResource().Resource == "jobs" && a.GetVerb() != "list") {
			t.Fatalf("binding touched the start cursor or changed a Job: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 1 || runs[0].Repository != gitlabNested {
		t.Fatalf("rebound runner lost the nested repository: %v, %v", runs, err)
	}
}

func TestGitLabNestedQueueKey(t *testing.T) {
	t.Parallel()
	e := gitlabEnv(t)
	e.enqueue(gitlabNested, queue.TriggerSchedule, queue.Queued)
	e.enqueue(strings.ToLower(gitlabNested), queue.TriggerSchedule, queue.AlreadyQueued)
	e.enqueue(gitlabSibling, queue.TriggerSchedule, queue.Queued)
	runs, err := e.runner.List(t.Context())
	if err != nil || len(runs) != 2 {
		t.Fatalf("want two distinct nested runs, got %v, %v", runs, err)
	}
	keys := map[string]string{runs[0].Repository: runs[0].Key, runs[1].Repository: runs[1].Key}
	if keys[gitlabNested] == "" || keys[gitlabSibling] == "" || keys[gitlabNested] == keys[gitlabSibling] {
		t.Fatalf("queue keys did not distinguish subgroup paths while preserving repository spelling: %v", keys)
	}
}

func TestGitLabNestedStartFence(t *testing.T) {
	t.Parallel()
	e := gitlabEnv(t)
	e.term(1)
	e.enqueue(gitlabNested, queue.TriggerSchedule, queue.Queued)
	ctx := t.Context()
	if _, err := e.runner.List(ctx); err != nil {
		t.Fatal(err)
	}
	var delayed clienttesting.PatchAction
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if delayed == nil {
			delayed, _ = a.(clienttesting.PatchAction)
			return true, nil, errors.New("lost start response")
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(ctx); !errors.Is(err, job.ErrStartUnknown) || delayed == nil {
		t.Fatalf("expected ambiguous start for the nested repository: %v", err)
	}
	e.enqueue(gitlabSibling, queue.TriggerManual, queue.Queued)
	next, err := bindGitLab(e, gitlabEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	e.runner = next
	e.queue = job.NewWithValidation(next, e.tokens, 1, e.metrics, gitLabFixtureName)
	e.term(2)
	e.reconcile()
	_, err = e.client.BatchV1().Jobs(namespace).Patch(ctx, delayed.GetName(), delayed.GetPatchType(), delayed.GetPatch(), metav1.PatchOptions{})
	if !apierrors.IsConflict(err) || e.running(gitlabNested) != 0 || e.running(gitlabSibling) != 1 {
		t.Fatalf("late nested start was not fenced while the sibling started: %v", err)
	}
	if !slices.Equal(e.tokens.minted, []string{gitlabNested, gitlabSibling}) {
		t.Fatalf("start acquired credentials for the wrong paths: %v", e.tokens.minted)
	}
}

func TestGitLabMalformedNestedJobDoesNotOwnQueueKey(t *testing.T) {
	t.Parallel()
	e := gitlabEnv(t)
	e.enqueue(gitlabNested, queue.TriggerSchedule, queue.Queued)
	ctx := t.Context()
	jobs := e.client.BatchV1().Jobs(namespace)
	j := e.jobs(gitlabNested)[0]
	for i, env := range j.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "RENOVATE_REPOSITORIES" {
			j.Spec.Template.Spec.Containers[0].Env[i].Value = gitlabSibling
		}
	}
	if _, err := jobs.Update(ctx, &j, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	alias := strings.ToLower(gitlabNested)
	e.enqueue(alias, queue.TriggerManual, queue.Queued)
	e.reconcile()
	stored, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
	if err != nil || stored.Spec.Suspend == nil || !*stored.Spec.Suspend {
		t.Fatalf("mismatched nested Job did not remain suspended: %v", err)
	}
	if e.running(alias) != 1 || !slices.Equal(e.tokens.minted, []string{alias}) {
		t.Fatalf("malformed Job prevented its healthy successor or acquired credentials: %v", e.tokens.minted)
	}
}
