package kubernetes_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
)

const (
	releaseName      = "renovate-server-revocations"
	sensitiveRelease = "private"
)

func pending(t *testing.T, q *kubernetes.Runner, want ...vcs.Credential) {
	t.Helper()
	got, err := q.PendingReleases(t.Context())
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("unexpected pending releases: count %d, error %v", len(got), err)
	}
}

func TestPendingReleases(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		client := fake.NewClientset()
		secrets := client.CoreV1().Secrets(namespace)
		q := kubernetes.New(nil, nil, secrets, nil, nil, nil)
		pending(t, q)
		a := vcs.Credential{Value: "first", ExpiresBy: time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano)}
		b := vcs.Credential{Value: "second", ExpiresBy: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)}
		if err := q.UpdateReleases(ctx, []vcs.Credential{a, b, b}, nil); err != nil {
			t.Fatal(err)
		}
		s, err := secrets.Get(ctx, releaseName, metav1.GetOptions{})
		if err != nil || len(s.OwnerReferences) != 0 {
			t.Fatal("missing or owned Secret")
		}
		if got := string(s.Data["pending.json"]); got != `[{"value":"first","expires_by":"2000-01-01T00:00:01Z"},{"value":"second","expires_by":"2000-01-01T01:00:00Z"}]` {
			t.Fatal("unexpected wire format")
		}
		time.Sleep(time.Second)
		q = kubernetes.New(nil, nil, secrets, nil, nil, nil)
		pending(t, q, a, b)
		if err := q.UpdateReleases(ctx, nil, nil); err != nil {
			t.Fatal(err)
		}
		pending(t, q, b)
		if err := q.UpdateReleases(ctx, nil, []vcs.Credential{b}); err != nil {
			t.Fatal(err)
		}
		pending(t, q)
		for _, action := range client.Actions() {
			if action.GetVerb() == "list" {
				t.Fatal("listed Secrets")
			}
		}
	})
}

type racingSecrets struct {
	coreclient.SecretInterface
	afterRead func()
}

func (s *racingSecrets) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error) {
	secret, err := s.SecretInterface.Get(ctx, name, opts)
	if s.afterRead != nil {
		s.afterRead()
		s.afterRead = nil
	}
	return secret, err
}

func (s *racingSecrets) Update(ctx context.Context, secret *corev1.Secret, opts metav1.UpdateOptions) (*corev1.Secret, error) {
	current, err := s.SecretInterface.Get(ctx, secret.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if current.ResourceVersion != secret.ResourceVersion {
		return nil, apierrors.NewConflict(corev1.Resource("secrets"), secret.Name, errors.New("stale version"))
	}
	return s.SecretInterface.Update(ctx, secret, opts)
}

func TestPendingConcurrentWriters(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	secrets := fake.NewClientset().CoreV1().Secrets(namespace)
	race := &racingSecrets{SecretInterface: secrets}
	first := kubernetes.New(nil, nil, race, nil, nil, nil)
	other := kubernetes.New(nil, nil, secrets, nil, nil, nil)
	expires := time.Now().Add(time.Hour).Format(time.RFC3339Nano)
	a := vcs.Credential{Value: "a", ExpiresBy: expires}
	b := vcs.Credential{Value: "b", ExpiresBy: expires}
	c := vcs.Credential{Value: "c", ExpiresBy: expires}
	race.afterRead = func() {
		if err := other.UpdateReleases(ctx, []vcs.Credential{a}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.UpdateReleases(ctx, []vcs.Credential{b}, nil); err != nil {
		t.Fatal(err)
	}
	pending(t, other, a, b)
	race.afterRead = func() {
		if err := other.UpdateReleases(ctx, []vcs.Credential{c}, nil); err != nil {
			t.Fatal(err)
		}
		current, err := secrets.Get(ctx, releaseName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		current.ResourceVersion = "2"
		if _, err := secrets.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.UpdateReleases(ctx, nil, []vcs.Credential{a}); err != nil {
		t.Fatal(err)
	}
	pending(t, other, b, c)
}

func TestPendingInvalidSecret(t *testing.T) {
	t.Parallel()
	const key = "pending.json"
	for name, corrupt := range map[string]func(*corev1.Secret){
		"foreign":     func(s *corev1.Secret) { s.Labels = nil },
		"owned":       func(s *corev1.Secret) { s.OwnerReferences = []metav1.OwnerReference{{Name: "job"}} },
		"wrong type":  func(s *corev1.Secret) { s.Type = corev1.SecretTypeTLS },
		"terminating": func(s *corev1.Secret) { now := metav1.Now(); s.DeletionTimestamp = &now },
		"extra data":  func(s *corev1.Secret) { s.Data["other"] = []byte(sensitiveRelease) },
		"broken":      func(s *corev1.Secret) { s.Data[key] = []byte(sensitiveRelease) },
		"null":        func(s *corev1.Secret) { s.Data[key] = []byte("null") },
		"unknown": func(s *corev1.Secret) {
			s.Data[key] = []byte(`[{"value":"x","expires_by":"2100-01-01T00:00:00Z","future":1}]`)
		},
		"deadline": func(s *corev1.Secret) { s.Data[key] = []byte(`[{"value":"x","expires_by":"private"}]`) },
		"empty":    func(s *corev1.Secret) { s.Data[key] = []byte(`[{"value":"","expires_by":"2030-01-01T00:00:00Z"}]`) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := fake.NewClientset()
			secrets := client.CoreV1().Secrets(namespace)
			q := kubernetes.New(nil, nil, secrets, nil, nil, nil)
			ctx := t.Context()
			add := []vcs.Credential{{Value: sensitiveRelease, ExpiresBy: time.Now().Add(time.Hour).Format(time.RFC3339Nano)}}
			if err := q.UpdateReleases(ctx, add, nil); err != nil {
				t.Fatal(err)
			}
			s, err := secrets.Get(ctx, releaseName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			corrupt(s)
			if _, err := secrets.Update(ctx, s, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			client.ClearActions()
			got, err := q.PendingReleases(ctx)
			if len(got) != 0 || err == nil || strings.Contains(err.Error(), sensitiveRelease) {
				t.Error("unsafe read")
			}
			if err := q.UpdateReleases(ctx, add, nil); err == nil || strings.Contains(err.Error(), sensitiveRelease) {
				t.Error("unsafe merge")
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" {
					t.Error("changed malformed Secret")
				}
			}
		})
	}
}

func TestPendingFailedWrite(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset()
	q := kubernetes.New(nil, nil, client.CoreV1().Secrets(namespace), nil, nil, nil)
	ctx := t.Context()
	expires := time.Now().Add(time.Hour).Format(time.RFC3339Nano)
	a := vcs.Credential{Value: sensitiveRelease, ExpiresBy: expires}
	if err := q.UpdateReleases(ctx, []vcs.Credential{a}, nil); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []vcs.Credential{
		{Value: strings.Repeat("x", corev1.MaxSecretSize), ExpiresBy: expires},
		{Value: sensitiveRelease, ExpiresBy: "bad"},
		{Value: "\xff", ExpiresBy: expires},
	} {
		if err := q.UpdateReleases(ctx, []vcs.Credential{bad}, []vcs.Credential{a}); err == nil {
			t.Error("accepted invalid data")
		}
		pending(t, q, a)
	}
	client.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New(sensitiveRelease)
	})
	if err := q.UpdateReleases(ctx, nil, []vcs.Credential{a}); err == nil || strings.Contains(err.Error(), sensitiveRelease) {
		t.Error("unsafe API error")
	}
	pending(t, q, a)
}
