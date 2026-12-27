package job_test

import (
	"errors"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
)

func TestRepositoryValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"Example-Org/My.App", true},
		{"example-org/my_app", true},
		{"example-org/my/app", false},
		{"example-org/..", false},
		{"example.org/my-app", false},
		{"example-org/my-app\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := &memory{}
			q := job.New(r, r, 1, metrics.New(prometheus.NewRegistry()))
			got, err := q.Enqueue(t.Context(), tc.name, queue.TriggerManual)
			if tc.valid && (err != nil || got != queue.Queued) {
				t.Fatalf("valid repository: got %q, %v", got, err)
			}
			if !tc.valid && !errors.Is(err, job.ErrInvalidRepository) {
				t.Fatalf("invalid repository: got %v", err)
			}
		})
	}
}

func TestRecoveryValidation(t *testing.T) {
	t.Parallel()
	r := &memory{}
	if _, err := r.Enqueue(t.Context(), "example-org/team/app", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	q := job.NewWithValidation(r, r, 1, metrics.New(prometheus.NewRegistry()), func(n string) bool { return n == "example-org/team/allowed" })
	if _, err := q.Enqueue(t.Context(), "example-org/team/allowed", queue.TriggerManual); err != nil {
		t.Fatal(err)
	}
	if err := q.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(r.attempts) != 1 || r.attempts[0] != "example-org/team/allowed" || len(r.runs) != 1 {
		t.Fatalf("runs after recovery: %v", r.runs)
	}
}
