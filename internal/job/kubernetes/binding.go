package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	bindingName    = "renovate-server-provider"
	labelInstance  = "renovate-server/instance"
	labelPrincipal = "renovate-server/principal"
)

// ErrForeign indicates that the queue belongs to a different provider, endpoint or principal.
var ErrForeign = errors.New("queue belongs to a different provider, endpoint or principal; use a separate namespace or drain and stop the old deployment, verify the " + releaseName + " Secret is empty and remove it if present, then delete the " + bindingName + " binding Secret")

var errMalformed = errors.New("malformed Renovate Job")

// Bind pins this namespace before the first use of the runner. A manual client
// without an authenticated principal can only join an already bound namespace.
func (q *Runner) Bind(ctx context.Context, b vcs.Binding, names vcs.Names) error {
	q.binding = b
	q.names = names
	s, err := q.secrets.Get(ctx, bindingName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && b.Principal != "" {
		if _, _, err := q.list(ctx, ""); err != nil {
			return err
		}
		if _, _, err := q.readReleases(ctx); err != nil {
			return err
		}
		immutable := true
		s, err = q.secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: bindingName, Labels: map[string]string{labelManagedBy: managedBy}},
			Immutable:  &immutable, Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"instance": []byte(b.Instance), "principal": []byte(b.Principal)},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			s, err = q.secrets.Get(ctx, bindingName, metav1.GetOptions{})
		}
	}
	if err != nil {
		return fmt.Errorf("open provider binding: %w", err)
	}
	principal := string(s.Data["principal"])
	if s.Immutable == nil || !*s.Immutable || s.DeletionTimestamp != nil || s.Labels[labelManagedBy] != managedBy || string(s.Data["instance"]) != b.Instance || principal == "" || (b.Principal != "" && principal != b.Principal) {
		return ErrForeign
	}
	q.binding.Principal = principal
	return nil
}

func (q *Runner) stamp(labels map[string]string) {
	if q.binding.Instance != "" {
		labels[labelInstance] = q.binding.Instance
		labels[labelPrincipal] = q.binding.Principal
	}
}

func (q *Runner) matches(labels map[string]string) bool {
	instance, principal := labels[labelInstance], labels[labelPrincipal]
	if instance == "" && principal == "" {
		return q.binding.Instance == "" || q.binding.AdoptLegacy
	}
	return instance == q.binding.Instance && principal == q.binding.Principal
}

func (q *Runner) checkJob(j *batchv1.Job) error {
	for _, labels := range []map[string]string{j.Labels, j.Spec.Template.Labels} {
		if instance := labels[labelInstance]; instance != "" && instance != q.binding.Instance {
			return ErrForeign
		}
		if principal := labels[labelPrincipal]; principal != "" && principal != q.binding.Principal {
			return ErrForeign
		}
	}
	if q.binding.Instance == "" {
		return nil
	}
	i := renovateContainer(j)
	if i < 0 {
		return errMalformed
	}
	repo := j.Annotations[annotationRepository]
	if err := q.checkEnv(j.Spec.Template.Spec.Containers[i].Env, repo, j.Name); err != nil {
		return err
	}
	if !q.names.Valid(repo) || j.Labels[labelRepository] != repositoryHash(q.names.Canonical(repo)) {
		return errMalformed
	}
	if j.Labels[labelInstance] == "" && j.Labels[labelPrincipal] == "" {
		if j.Spec.Template.Labels[labelInstance] != "" || j.Spec.Template.Labels[labelPrincipal] != "" {
			return errMalformed
		}
		if !q.binding.AdoptLegacy {
			return ErrForeign
		}
	}
	if !q.matches(j.Labels) {
		return errMalformed
	}
	return nil
}

func (q *Runner) checkEnv(vars []corev1.EnvVar, repo, name string) error {
	p := q.template.platform
	var platform, endpoint, repository, token int
	var target string
	var source *corev1.EnvVarSource
	for _, env := range vars {
		switch env.Name {
		case "RENOVATE_PLATFORM":
			if env.Value != p.Name {
				return ErrForeign
			}
			platform++
		case endpointVariable:
			if strings.TrimRight(env.Value, "/") != strings.TrimRight(p.Endpoint, "/") {
				return ErrForeign
			}
			endpoint++
		case "RENOVATE_REPOSITORIES":
			repository++
			target = env.Value
		case "RENOVATE_TOKEN":
			token++
			source = env.ValueFrom
		}
	}
	if platform != 1 || endpoint != 1 || repository != 1 || target != repo {
		return errMalformed
	}
	if token != 1 || source == nil || source.SecretKeyRef == nil || source.SecretKeyRef.Name != name || source.SecretKeyRef.Key != tokenKey {
		return errMalformed
	}
	return nil
}
