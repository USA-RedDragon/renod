package kubernetes_test

import (
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const instanceKey = "renovate-server/instance"

func (e *env) bound(platform vcs.Platform, principal string, legacy bool) (*kubernetes.Runner, error) {
	e.t.Helper()
	tmpl, err := kubernetes.ParseTemplate([]byte(manifest), platform)
	if err != nil {
		e.t.Fatal(err)
	}
	j := e.client.BatchV1().Jobs(namespace)
	r := kubernetes.New(j, j, e.client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), tmpl, e.tokens)
	return r, r.Bind(e.t.Context(), vcs.NewBinding(platform, principal, legacy), vcs.OwnerNames())
}
func TestBinding(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	p := testPlatform()
	ctx := t.Context()
	r, err := e.bound(p, "1", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Enqueue(ctx, "example-org/app", queue.TriggerWebhook, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = e.bound(p, "1", false); err != nil {
		t.Fatal(err)
	}
	other := p
	other.Name = "alternate"
	elsewhere := p
	elsewhere.Endpoint += "/elsewhere"
	for _, foreign := range []vcs.Platform{other, elsewhere} {
		if _, err = e.bound(foreign, "1", false); err == nil {
			t.Fatal("foreign instance adopted queue")
		}
	}
	if _, err = e.bound(p, "2", false); err == nil {
		t.Fatal("wrong principal adopted queue")
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 1 {
		t.Fatalf("list: %v, %v", runs, err)
	}
	if _, _, err = r.Start(ctx, runs[0], vcs.Credential{Value: "shared"}); err != nil {
		t.Fatal(err)
	}
	secrets := e.client.CoreV1().Secrets(namespace)
	s, err := secrets.Get(ctx, runs[0].Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if s.Labels[instanceKey] == "" {
		t.Fatal("unbound token")
	}
	s.Labels[instanceKey] = "other"
	if _, err = secrets.Update(ctx, s, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = r.Cleanup(ctx, runs[0], time.Now().Add(time.Second)); err == nil || len(e.tokens.revoked) > 0 {
		t.Fatal("foreign token released")
	}
}
func TestLegacyBinding(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue("example-org/app", queue.TriggerManual, queue.Queued)
	p := testPlatform()
	if _, err := e.bound(p, "1", false); err == nil {
		t.Fatal("non-legacy provider accepted unlabelled work")
	}
	other := p
	other.Endpoint += "/elsewhere"
	if _, err := e.bound(other, "1", true); err == nil {
		t.Fatal("adopted wrong frozen endpoint")
	}
	r, err := e.bound(p, "1", true)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(t.Context())
	if err != nil || len(runs) != 1 {
		t.Fatalf("legacy adoption failed: %v", err)
	}
}
