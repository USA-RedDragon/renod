package cmd_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const failoverNS = "renovate"

func TestFailedCursorReleaseSurvivesTermEnd(t *testing.T) {
	t.Parallel()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/installation/token" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer api.Close()
	gh, err := github.New(api.URL, 1, fixtureKey(t), api.Client())
	if err != nil {
		t.Fatal(err)
	}
	kube := fake.NewClientset()
	jobs := kube.BatchV1().Jobs(failoverNS)
	runner := kubernetes.New(jobs, jobs, kube.CoreV1().Secrets(failoverNS), kube.CoordinationV1().Leases(failoverNS), nil, gh)
	gh.SetReleaseStore(runner)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := runner.List(ctx); err != nil {
		t.Fatal(err)
	}
	kube.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		cancel()
		return true, nil, context.Canceled
	})
	observed := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "waiting", UID: "uid"}}
	run := job.Run{ID: string(observed.UID), Name: observed.Name, Reference: observed}
	cred := vcs.Credential{Value: "fixture-discard", ExpiresBy: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}
	_, started, err := runner.Start(ctx, run, cred)
	if started || !errors.Is(err, job.ErrStartUnknown) || ctx.Err() == nil {
		t.Fatalf("start: %v, %v", started, err)
	}
	gh.Drain(context.WithoutCancel(ctx))
	pending, err := runner.PendingReleases(t.Context())
	if err != nil || len(pending) != 1 || pending[0] != cred {
		t.Fatalf("pending releases after failed advance: count=%d, err=%v", len(pending), err)
	}
}
