package kubernetes_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgo "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
)

const previousToken = "previous"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestStartPatchDeadline(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	patched := false
	client, err := clientgo.NewForConfig(&rest.Config{Host: "https://example.org", Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := `{}`
		switch req.Method {
		case http.MethodGet:
			body = `{"items":[{"metadata":{"name":"example","annotations":{"renovate-server/repository":"example-org/app"}},"spec":{"suspend":true}}]}`
			if strings.Contains(req.URL.Path, "/leases/") {
				body = `{"metadata":{"name":"renovate-server-start","resourceVersion":"1"}}`
			}
		case http.MethodPatch:
			patched = true
			deadline, ok := req.Context().Deadline()
			if !ok || time.Until(deadline) > 4*time.Second {
				t.Error("start PATCH can exceed the lease renewal margin")
			}
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	q := job.New(kubernetes.New(client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), client.CoordinationV1().Leases(namespace), nil, e.tokens), e.tokens, 1, e.metrics)
	if err := q.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !patched {
		t.Fatal("no start PATCH")
	}
}

func TestLostStartResponse(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const other = "test/next"
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.enqueue(other, queue.TriggerSchedule, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if p, ok := a.(clienttesting.PatchAction); ok && p.GetName() == job.Name {
			*job.Spec.Suspend = false
			if err := e.client.Tracker().Update(a.GetResource(), &job, namespace); err != nil {
				t.Fatal(err)
			}
			return true, nil, io.ErrUnexpectedEOF
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if e.running(recoveryRepo) != 1 || e.running(other) != 0 {
		t.Error("lost response exceeded concurrency limit")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(e.metrics.Running) != 1 || testutil.ToFloat64(e.metrics.Queued) != 1 {
		t.Error("incorrect gauges after lost response")
	}
}

func TestRejectedStartRemovesSecret(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), job.Name, errors.New("patch denied"))
	})
	if err := e.queue.Reconcile(t.Context()); err == nil {
		t.Fatal("expected failed start")
	}
	if len(e.tokens.revoked) != 1 || e.tokens.revoked[0] != "token-of-"+recoveryRepo {
		t.Fatal("rejected token not revoked")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("token left after rejected start: %v", err)
	}
}

func (e *env) seedPreviousToken() {
	e.t.Helper()
	job := e.jobs(recoveryRepo)[0]
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            job.Name,
			ResourceVersion: "1",
			Labels:          map[string]string{"app.kubernetes.io/managed-by": "renovate-server"},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID}},
		},
		Data: map[string][]byte{"token": []byte(previousToken)},
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Create(e.t.Context(), secret, metav1.CreateOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func TestRefreshTokenAfterRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	secrets := e.client.CoreV1().Secrets(namespace)
	e.seedPreviousToken()
	e.restart(manifest, 1)
	e.reconcile()
	got, err := secrets.Get(t.Context(), job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(e.tokens.revoked) != 1 || e.tokens.revoked[0] != previousToken {
		t.Fatal("superseded token not revoked")
	}
	if string(got.Data["token"]) != "token-of-"+recoveryRepo || e.running(recoveryRepo) != 1 {
		t.Fatal("stale token not replaced")
	}
}

func TestPromotedStartMetric(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		job.Annotations["renovate-server/trigger"] = string(queue.TriggerManual)
		if err := e.client.Tracker().Update(a.GetResource(), &job, namespace); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	e.reconcile()
	if testutil.ToFloat64(e.metrics.RunsStarted.WithLabelValues(string(queue.TriggerManual))) != 1 {
		t.Error("counted promoted run as scheduled")
	}
}

func TestAmbiguousStartKeepsTokenUntilFenced(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	first := true
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if first {
			first = false
			return true, nil, io.ErrUnexpectedEOF
		}
		return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), "job", io.ErrUnexpectedEOF)
	})
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) || len(e.tokens.revoked) != 0 {
		t.Fatal("ambiguous start revoked")
	}
	job := e.jobs(recoveryRepo)[0]
	e.restart(manifest, 1)
	if err := e.queue.Reconcile(t.Context()); err == nil {
		t.Fatal("late start not fenced")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); err != nil {
		t.Fatal("lost original Secret")
	}
	for _, a := range e.client.Actions() {
		if a.Matches("update", "secrets") {
			t.Fatal("overwrote a token while a late start could still succeed")
		}
	}
}

func TestUnstoredTokenRevoked(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.client.PrependReactor("create", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("denied") })
	if err := e.queue.Reconcile(t.Context()); err == nil || len(e.tokens.revoked) != 1 {
		t.Fatal("unpublished token forgotten")
	}
}

func TestAmbiguousStartThenAccessLost(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if p, ok := a.(clienttesting.PatchAction); ok && strings.Contains(string(p.GetPatch()), `"suspend":false`) {
			return true, nil, io.ErrUnexpectedEOF
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) || len(e.tokens.revoked) != 0 {
		t.Fatal("ambiguous start revoked")
	}
	e.tokens.errs[recoveryRepo] = vcs.ErrNotAccessible
	e.restart(manifest, 1)
	e.reconcile()
	if len(e.tokens.revoked) != 1 || len(e.jobs(recoveryRepo)) != 0 {
		t.Fatal("dropped Job left a token behind")
	}
}

func TestLostReplacementResponse(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.seedPreviousToken()
	e.client.PrependReactor("update", "secrets", func(a clienttesting.Action) (bool, runtime.Object, error) {
		update, ok := a.(clienttesting.UpdateAction)
		if !ok {
			t.Fatal("expected Secret update")
		}
		if err := e.client.Tracker().Update(a.GetResource(), update.GetObject(), namespace); err != nil {
			t.Fatal(err)
		}
		return true, nil, io.ErrUnexpectedEOF
	})
	e.restart(manifest, 1)
	if err := e.queue.Reconcile(t.Context()); err == nil || len(e.tokens.revoked) != 2 || e.tokens.revoked[0] != previousToken || e.tokens.revoked[1] != "token-of-"+recoveryRepo {
		t.Fatal("lost a token on unconfirmed replacement")
	}
}
