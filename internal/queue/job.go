package queue

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

const (
	jobKind       = "Job"
	jobAPIVersion = "batch/v1"
	containerName = "renovate"
	tokenKey      = "token"

	labelManagedBy  = "app.kubernetes.io/managed-by"
	managedBy       = "renovate-server"
	labelRepository = "renovate-server/repository-hash"

	annotationRepository = "renovate-server/repository"
	annotationTrigger    = "renovate-server/trigger"
	annotationQueuedAt   = "renovate-server/queued-at"
	annotationRerun      = "renovate-server/rerun"
	annotationSettled    = "renovate-server/settled"
	annotationAttempt    = "renovate-server/start-attempt"
	annotationExpiry     = "renovate-server/token-expires-by"
	annotationTTL        = "renovate-server/ttl-seconds-after-finished"

	// An installation token expires after an hour, so a longer run would fail.
	defaultDeadlineSeconds = 3600
	defaultTTLSeconds      = 24 * 3600

	maxSlug    = 30
	hashLength = 16
)

var (
	// ErrInvalidTemplate is returned for a Job manifest that cannot run Renovate.
	ErrInvalidTemplate = errors.New("invalid Job template")
	// ErrInvalidRepository is returned for a name that is not owner/name.
	ErrInvalidRepository = errors.New("invalid repository name")
)

// Template is the Job manifest that each run is made from.
type Template struct {
	job      batchv1.Job
	endpoint string
}

// LoadTemplate reads a Job manifest. endpoint is the GitHub API URL given to Renovate.
func LoadTemplate(path, endpoint string) (*Template, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the Job template: %w", err)
	}
	return ParseTemplate(data, endpoint)
}

// ParseTemplate is LoadTemplate for a manifest in memory.
func ParseTemplate(data []byte, endpoint string) (*Template, error) {
	var job batchv1.Job
	if err := yaml.UnmarshalStrict(data, &job); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidTemplate, err)
	}
	if job.Kind != jobKind || job.APIVersion != jobAPIVersion {
		return nil, fmt.Errorf("%w: want kind Job of batch/v1", ErrInvalidTemplate)
	}
	index := renovateContainer(&job)
	if index < 0 {
		return nil, fmt.Errorf("%w: no container named %s", ErrInvalidTemplate, containerName)
	}
	if job.Spec.Template.Spec.Containers[index].Image == "" {
		return nil, fmt.Errorf("%w: the %s container has no image", ErrInvalidTemplate, containerName)
	}
	setDefault(&job.Spec.BackoffLimit, 0)
	setDefault(&job.Spec.ActiveDeadlineSeconds, defaultDeadlineSeconds)
	setDefault(&job.Spec.TTLSecondsAfterFinished, defaultTTLSeconds)
	setDefault(&job.Spec.Template.Spec.AutomountServiceAccountToken, false)
	if job.Spec.Template.Spec.RestartPolicy == "" {
		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
	}
	return &Template{job: job, endpoint: endpoint}, nil
}

func setDefault[T any](field **T, value T) {
	if *field == nil {
		*field = &value
	}
}

func renovateContainer(job *batchv1.Job) int {
	return slices.IndexFunc(job.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
		return c.Name == containerName
	})
}

// build returns the suspended Job of one run. The token comes from a Secret
// with the same name, which is created when the Job starts.
func (t *Template) build(repository, name string, trigger Trigger, now time.Time) *batchv1.Job {
	job := t.job.DeepCopy()
	hash := repositoryHash(repository)
	job.Name = name
	job.GenerateName = ""
	job.Namespace = ""

	labels := map[string]string{labelManagedBy: managedBy, labelRepository: hash}
	setAll(&job.Labels, labels)
	setAll(&job.Spec.Template.Labels, labels)
	setAll(&job.Annotations, map[string]string{
		annotationRepository: repository,
		annotationTrigger:    string(trigger),
		annotationQueuedAt:   now.UTC().Format(time.RFC3339Nano),
	})
	setAll(&job.Spec.Template.Annotations, map[string]string{annotationRepository: repository})
	suspend := true
	job.Spec.Suspend = &suspend

	container := &job.Spec.Template.Spec.Containers[renovateContainer(job)]
	managed := []corev1.EnvVar{
		{Name: "RENOVATE_PLATFORM", Value: "github"},
		{Name: "RENOVATE_ENDPOINT", Value: t.endpoint},
		{Name: "RENOVATE_REPOSITORIES", Value: repository},
		{Name: "RENOVATE_TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: job.Name},
			Key:                  tokenKey,
		}}},
	}
	container.Env = slices.DeleteFunc(container.Env, func(env corev1.EnvVar) bool {
		return slices.ContainsFunc(managed, func(m corev1.EnvVar) bool { return m.Name == env.Name })
	})
	container.Env = append(container.Env, managed...)
	return job
}

func tokenSecret(job *batchv1.Job, token string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        job.Name,
			Annotations: map[string]string{annotationExpiry: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)},
			Labels:      map[string]string{labelManagedBy: managedBy},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: jobAPIVersion, Kind: jobKind, Name: job.Name, UID: job.UID},
			},
		},
		Data: map[string][]byte{tokenKey: []byte(token)},
	}
}

func setAll(dst *map[string]string, values map[string]string) {
	if *dst == nil {
		*dst = make(map[string]string, len(values))
	}
	for k, v := range values {
		(*dst)[k] = v
	}
}

func validRepository(name string) bool {
	return regexp.MustCompile(`^[A-Za-z0-9_-]+/[A-Za-z0-9._-]+$`).MatchString(name)
}

// GitHub names are case-insensitive, so the hash is too.
func repositoryHash(repository string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(repository)))
	return hex.EncodeToString(sum[:])[:hashLength]
}

func jobName(repository, previousUID string) string {
	_, name, _ := strings.Cut(strings.ToLower(repository), "/")
	slug := regexp.MustCompile(`[^a-z0-9]+`).ReplaceAllString(name, "-")
	if len(slug) > maxSlug {
		slug = slug[:maxSlug]
	}
	parts := []string{"renovate"}
	if slug = strings.Trim(slug, "-"); slug != "" {
		parts = append(parts, slug)
	}
	parts = append(parts, repositoryHash(repository+":"+previousUID))
	return strings.Join(parts, "-")
}
