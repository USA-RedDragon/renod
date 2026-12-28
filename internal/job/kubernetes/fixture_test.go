package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/kubernetes"
	"github.com/USA-RedDragon/renod/internal/job/runnertest"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	clienttesting "k8s.io/client-go/testing"
)

type fixture struct {
	t             *testing.T
	client        *fake.Clientset
	template      *kubernetes.Template
	mu            sync.Mutex
	starts, exits []string
	gate          func()
	term          int32
}

func newFixture(t *testing.T, opts runnertest.Options) runnertest.Fixture {
	t.Helper()
	platform := testPlatform()
	platform.Deadline = opts.Deadline
	template := manifest
	if opts.RetryOnRateLimit {
		template = rateLimitTemplate()
	}
	text := strings.Replace(template, "spec:", fmt.Sprintf("spec:\n  ttlSecondsAfterFinished: %d", opts.TTL/time.Second), 1)
	tmpl, err := kubernetes.ParseTemplate([]byte(text), platform)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, client: fake.NewClientset(), template: tmpl}
	tracker := &versionedTracker{ObjectTracker: f.client.Tracker(), fixture: f}
	f.client.PrependReactor("*", "*", clienttesting.ObjectReaction(tracker))
	return f
}

// Fake serializes reactions, but its default tracker does not assign versions
// or enforce optimistic concurrency.
type versionedTracker struct {
	clienttesting.ObjectTracker
	fixture *fixture
	version int
}

func (v *versionedTracker) Create(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.CreateOptions) error {
	m, err := meta.Accessor(obj)
	if err != nil {
		return err
	}
	v.version++
	m.SetUID(types.UID(fmt.Sprintf("uid-%d", v.version)))
	m.SetResourceVersion(strconv.Itoa(v.version))
	return v.ObjectTracker.Create(gvr, obj, ns, opts...)
}

func (v *versionedTracker) check(gvr schema.GroupVersionResource, ns, name string, p *metav1.Preconditions) (runtime.Object, error) {
	current, err := v.Get(gvr, ns, name)
	if err != nil {
		return nil, err
	}
	m, err := meta.Accessor(current)
	if err != nil {
		return nil, err
	}
	if p != nil && (p.UID != nil && *p.UID != m.GetUID() || p.ResourceVersion != nil && *p.ResourceVersion != m.GetResourceVersion()) {
		return nil, apierrors.NewConflict(gvr.GroupResource(), name, errors.New("stale observation"))
	}
	return current, nil
}

func (v *versionedTracker) Delete(gvr schema.GroupVersionResource, ns, name string, opts ...metav1.DeleteOptions) error {
	if len(opts) > 0 {
		if _, err := v.check(gvr, ns, name, opts[0].Preconditions); err != nil {
			return err
		}
	}
	return v.ObjectTracker.Delete(gvr, ns, name, opts...)
}

func (v *versionedTracker) Patch(gvr schema.GroupVersionResource, obj runtime.Object, ns string, _ ...metav1.PatchOptions) error {
	return v.Update(gvr, obj, ns)
}

func (v *versionedTracker) Update(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.UpdateOptions) error {
	m, err := meta.Accessor(obj)
	if err != nil {
		return err
	}
	uid, rv := m.GetUID(), m.GetResourceVersion()
	current, err := v.check(gvr, ns, m.GetName(), &metav1.Preconditions{UID: &uid, ResourceVersion: &rv})
	if err != nil {
		return err
	}
	v.version++
	m.SetResourceVersion(strconv.Itoa(v.version))
	if err := v.ObjectTracker.Update(gvr, obj, ns, opts...); err != nil {
		return err
	}
	old, wasJob := current.(*batchv1.Job)
	updated, isJob := obj.(*batchv1.Job)
	if wasJob && isJob && old.Spec.Suspend != nil && *old.Spec.Suspend && (updated.Spec.Suspend == nil || !*updated.Spec.Suspend) {
		f := v.fixture
		f.mu.Lock()
		f.starts = append(f.starts, string(uid))
		f.mu.Unlock()
	}
	return nil
}

func (f *fixture) backend(issuer runnertest.Issuer) *fixtureRunner {
	source := &watchSource{JobInterface: f.client.BatchV1().Jobs(namespace)}
	client := &launchClient{JobInterface: source, fixture: f}
	secrets := f.client.CoreV1().Secrets(namespace)
	leases := f.client.CoordinationV1().Leases(namespace)
	return &fixtureRunner{Runner: kubernetes.New(client, source, secrets, leases, f.template, issuer), source: source}
}

func (f *fixture) Open(issuer runnertest.Issuer) job.Runner {
	r := f.backend(issuer)
	if issuer != nil {
		f.term++
		leader := env{t: f.t, client: f.client, runner: r.Runner}
		leader.term(f.term)
	}
	return r
}

func (f *fixture) Check(ctx context.Context) error { return f.backend(nil).CheckAPI(ctx) }
func (f *fixture) Restart()                        { f.client.ClearActions() }

// The fake does not replay events from the LIST version. Deliver the initial
// notification only after the reflector has registered its watch.
type fixtureRunner struct {
	*kubernetes.Runner
	source *watchSource
}

type watchSource struct {
	batchclient.JobInterface
	initial func()
}

func (s *watchSource) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	stream, err := s.JobInterface.Watch(ctx, opts)
	if err == nil && s.initial != nil {
		s.initial()
		s.initial = nil
	}
	return stream, err
}

func (r *fixtureRunner) Watch(ctx context.Context, changed func(job.Change)) {
	first := true
	r.Runner.Watch(ctx, func(change job.Change) {
		if first {
			first = false
			r.source.initial = func() { changed(change) }
			return
		}
		changed(change)
	})
}

func (f *fixture) Finish(id string, result runnertest.Result) {
	f.t.Helper()
	jobs := f.client.BatchV1().Jobs(namespace)
	list, err := jobs.List(f.t.Context(), metav1.ListOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	for i := range list.Items {
		j := &list.Items[i]
		if string(j.UID) != id {
			continue
		}
		if j.Spec.Suspend == nil || *j.Spec.Suspend || len(j.Status.Conditions) != 0 {
			f.t.Fatal("worker not running")
		}
		kind := batchv1.JobComplete
		if result != runnertest.Success {
			kind = batchv1.JobFailed
		}
		condition := batchv1.JobCondition{Type: kind, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}
		if result == runnertest.RateLimited {
			condition.Reason = policyReason
		}
		j.Status.Conditions = []batchv1.JobCondition{condition}
		if _, err := jobs.UpdateStatus(f.t.Context(), j, metav1.UpdateOptions{}); err != nil {
			f.t.Fatal(err)
		}
		f.mu.Lock()
		f.exits = append(f.exits, id)
		f.mu.Unlock()
		return
	}
	f.t.Fatalf("worker %s not found", id)
}

func (f *fixture) Observe() runnertest.Evidence {
	f.t.Helper()
	secrets, err := f.client.CoreV1().Secrets(namespace).List(f.t.Context(), metav1.ListOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	evidence := runnertest.Evidence{Starts: slices.Clone(f.starts), Exits: slices.Clone(f.exits)}
	for _, secret := range secrets.Items {
		if len(secret.OwnerReferences) != 1 || len(secret.Data["token"]) == 0 {
			f.t.Fatal("missing token or owner")
		}
		evidence.Owners = append(evidence.Owners, string(secret.OwnerReferences[0].UID))
	}
	return evidence
}
func (f *fixture) HoldStart(entered chan<- struct{}, resume <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate = func() { close(entered); <-resume }
}

// Blocking a reactor would hold the fake client lock and prevent takeover.
type launchClient struct {
	batchclient.JobInterface
	fixture *fixture
}

func (c *launchClient) Patch(ctx context.Context, name string, kind types.PatchType, data []byte, opts metav1.PatchOptions, resources ...string) (*batchv1.Job, error) {
	var change batchv1.Job
	if err := json.Unmarshal(data, &change); err != nil {
		return nil, err
	}
	if change.Spec.Suspend != nil && !*change.Spec.Suspend {
		f := c.fixture
		f.mu.Lock()
		gate := f.gate
		f.gate = nil
		f.mu.Unlock()
		if gate != nil {
			gate()
		}
	}
	return c.JobInterface.Patch(ctx, name, kind, data, opts, resources...)
}
