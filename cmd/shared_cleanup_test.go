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
	"github.com/prometheus/client_golang/prometheus"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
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
				ctx := t.Context()
				kube := fake.NewClientset()
				platform := protocol.Platform(endpoint)
				client := protocol.New(endpoint, shared, "", filter.NewWithNames(repos, false, protocol.Names()), &http.Client{Transport: releaseMetricsTransport(func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodGet || r.Header.Get("Authorization") != "token "+shared {
						t.Errorf("unexpected credential operation %s", r.Method)
					}
					repo := strings.TrimPrefix(r.URL.Path, "/api/v1/repos/")
					body := fmt.Sprintf(`{"id":1,"full_name":%q,"clone_url":%q,"fork":false,"has_pull_requests":true,"permissions":{"pull":true,"push":true}}`, repo, endpoint+"/"+repo+".git")
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
				})})
				tmpl, err := kubernetes.LoadTemplate("../job.example.yaml", platform)
				if err != nil {
					t.Fatal(err)
				}
				jobs := kube.BatchV1().Jobs(failoverNS)
				secrets := kube.CoreV1().Secrets(failoverNS)
				r := kubernetes.New(jobs, jobs, secrets, kube.CoordinationV1().Leases(failoverNS), tmpl, client)
				if err = r.Bind(ctx, vcs.NewBinding(platform, "1", false), protocol.Names()); err != nil {
					t.Fatal(err)
				}
				gate := &parallelCleanup{Runner: r, started: make(chan string, 2), release: make(chan struct{})}
				q := job.New(gate, client, 2, metrics.New(prometheus.NewRegistry()))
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
				synctest.Wait()
				if len(gate.started) != 2 {
					t.Error("cleanups did not overlap")
				}
				close(gate.release)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				remaining, err := secrets.List(ctx, metav1.ListOptions{})
				if err != nil || len(remaining.Items) != 1 || remaining.Items[0].Name != "renovate-server-provider" {
					t.Fatal("expected only the binding Secret after parallel cleanup")
				}
				if cred, err := client.Acquire(ctx, repos[0]); err != nil || cred.Value != shared {
					t.Fatal("shared token not reusable")
				}
			})
		})
	}
}
