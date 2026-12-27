package kubernetes

import (
	"strconv"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

const (
	annotationRetryEnabled = "renovate-server/retry-on-rate-limit"
	annotationRetryCount   = "renovate-server/retry-count"
	annotationNotBefore    = "renovate-server/not-before"
	rateLimitExitCode      = 75
)

func retryAllowed(j *batchv1.Job) bool {
	policy := j.Spec.PodFailurePolicy
	if j.Annotations[annotationRetryEnabled] != annotationOn || policy == nil {
		return false
	}
	// Kubernetes reports the action, not the exit code, in the reason.
	matched := false
	for _, rule := range policy.Rules {
		if rule.Action != batchv1.PodFailurePolicyActionFailJob {
			continue
		}
		exit := rule.OnExitCodes
		if matched || len(rule.OnPodConditions) != 0 || exit == nil || exit.ContainerName == nil || *exit.ContainerName != containerName ||
			exit.Operator != batchv1.PodFailurePolicyOnExitCodesOpIn || len(exit.Values) != 1 || exit.Values[0] != rateLimitExitCode {
			return false
		}
		matched = true
	}
	return matched
}

func describeRetry(j *batchv1.Job, run *job.Run) {
	// Store scheduled priority in the legacy trigger so older webhook replicas
	// can still promote a delayed retry during a rolling update.
	if run.Trigger == queue.TriggerSchedule && j.Annotations[annotationRetryCount] != "" {
		run.Trigger = queue.TriggerRetry
		run.RetryCount, _ = strconv.Atoi(j.Annotations[annotationRetryCount])
		if run.RetryCount < 1 {
			return
		}
		run.NotBefore, _ = time.Parse(time.RFC3339Nano, j.Annotations[annotationNotBefore])
	}
	if !run.Failed || !retryAllowed(j) {
		return
	}
	for _, c := range j.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue && c.Reason == "PodFailurePolicy" {
			run.Retryable = true
			run.FinishedAt = c.LastTransitionTime.Time
			return
		}
	}
}

func scheduleRetry(queued *batchv1.Job, previous job.Run, key string) bool {
	at, ok := previous.NextRetry()
	if !ok || queued.Name != jobName(key, previous.ID) || !retryAllowed(queued) {
		return false
	}
	queued.Annotations[annotationTrigger] = string(queue.TriggerSchedule)
	queued.Annotations[annotationRetryCount] = strconv.Itoa(previous.RetryCount + 1)
	queued.Annotations[annotationNotBefore] = at.UTC().Format(time.RFC3339Nano)
	return true
}
