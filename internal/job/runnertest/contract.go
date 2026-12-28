package runnertest

import (
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	repository = "example-org/Project"
	other      = "example-org/other"
)

// Run tests each scenario against fresh storage using real controllers.
func Run(t *testing.T, factory Factory) {
	t.Helper()
	run(t, factory, 2, map[string]func(*suite){
		"recovery":                 recovery,
		"interrupted settlement":   interruptedSettlement,
		"cleanup pending":          cleanupPending,
		"unknown start":            unknownStart,
		"watch":                    watchChanges,
		"conditional drop":         conditionalDrop,
		"independent writers":      independentWriters,
		"promotion during acquire": promoteDuringAcquire,
		"priority and capacity":    priority,
	})
	run(t, factory, 1, map[string]func(*suite){"transient failure": transientFailure})
	run(t, factory, 8, map[string]func(*suite){"parallel cleanup": parallelCleanup})
}

// Retries checks the result and durable scheduling contract of each backend.
func Retries(t *testing.T, factory Factory) {
	t.Helper()
	for _, tc := range []struct {
		name     string
		enabled  bool
		scenario func(*suite)
	}{
		{"disabled", false, noRetry},
		{"restart and promotion", true, retryAndPromote},
		{"cleanup failure", true, failedCleanupDoesNotRetry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := factory(t, Options{Concurrency: 1, TTL: time.Hour, Deadline: time.Minute, RetryOnRateLimit: tc.enabled})
			if err := f.Check(t.Context()); err != nil {
				t.Fatal(err)
			}
			s := &suite{t: t, Fixture: f, limit: 1, issuer: &Recorder{}}
			s.open()
			tc.scenario(s)
		})
	}
}

// Handoff checks that even a stale leader cannot exceed a single slot.
func Handoff(t *testing.T, factory Factory) {
	t.Helper()
	run(t, factory, 1, map[string]func(*suite){
		"superseded plan":        supersededPlan,
		"handoff during acquire": duringAcquire,
		"handoff during launch":  func(s *suite) { handoff(s, s.HoldStart, false) },
		"list fences late start": func(s *suite) { handoff(s, s.HoldStart, true) },
	})
}

func run(t *testing.T, factory Factory, limit int, scenarios map[string]func(*suite)) {
	t.Helper()
	for name, scenario := range scenarios {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := factory(t, Options{Concurrency: limit, TTL: time.Hour, Deadline: time.Minute})
			if err := f.Check(t.Context()); err != nil {
				t.Fatal(err)
			}
			s := &suite{t: t, Fixture: f, limit: limit, issuer: &Recorder{}}
			s.open()
			scenario(s)
		})
	}
}

type suite struct {
	Fixture
	t          *testing.T
	limit      int
	issuer     *Recorder
	runner     job.Runner
	controller *job.Controller
	metrics    *metrics.Metrics
}

func (s *suite) open() {
	s.runner = s.Open(s.issuer)
	s.metrics = metrics.New(prometheus.NewRegistry())
	s.controller = s.newController(s.runner)
}

func (s *suite) newController(r job.Runner) *job.Controller {
	return job.New(r, s.issuer, s.limit, s.metrics)
}

func (s *suite) restart() { s.Restart(); s.open() }

func (s *suite) writer() *job.Controller {
	return job.New(s.Open(nil), nil, s.limit, metrics.New(prometheus.NewRegistry()))
}

func (s *suite) enqueue(repo string, trigger queue.Trigger, want queue.Outcome) {
	s.t.Helper()
	c := s.writer()
	if got, err := c.Enqueue(s.t.Context(), repo, trigger); err != nil || got != want {
		s.t.Fatalf("enqueue %s (%s): %q, %v; want %q", repo, trigger, got, err, want)
	}
}

func (s *suite) reconcile() {
	s.t.Helper()
	if err := s.controller.Reconcile(s.t.Context()); err != nil {
		s.t.Fatal(err)
	}
}

func (s *suite) list(count int) map[string]job.Run {
	s.t.Helper()
	runs, err := s.runner.List(s.t.Context())
	if err != nil {
		s.t.Fatal(err)
	}
	if len(runs) != count {
		s.t.Fatalf("got %d runs; want %d", len(runs), count)
	}
	byID := make(map[string]job.Run, count)
	for _, run := range runs {
		if run.ID == "" || byID[run.ID].ID != "" {
			s.t.Fatal("missing or duplicate run ID")
		}
		byID[run.ID] = run
	}
	return byID
}

func (s *suite) only(state queue.State) job.Run {
	s.t.Helper()
	for _, run := range s.list(1) {
		if run.State != state || run.Repository != repository {
			s.t.Fatalf("run %s: state %d repo %s; want state %d repo %s", run.ID, run.State, run.Repository, state, repository)
		}
		return run
	}
	panic("missing run")
}

func (s *suite) evidence(starts, exits, owners []string) {
	s.t.Helper()
	got := s.Observe()
	if !slices.Equal(got.Starts, starts) {
		s.t.Fatalf("worker starts %v; want %v", got.Starts, starts)
	}
	if !slices.Equal(got.Exits, exits) {
		s.t.Fatalf("worker exits %v; want %v", got.Exits, exits)
	}
	slices.Sort(got.Owners)
	owners = slices.Clone(owners)
	slices.Sort(owners)
	if !slices.Equal(got.Owners, owners) {
		s.t.Fatalf("credential owners %v; want %v", got.Owners, owners)
	}
}

func recovery(s *suite) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	waiting := s.only(queue.Waiting)
	s.enqueue("EXAMPLE-ORG/project", queue.TriggerManual, queue.AlreadyQueued)
	s.restart()
	promoted := s.only(queue.Waiting)
	if promoted.ID != waiting.ID || !promoted.QueuedAt.Equal(waiting.QueuedAt) || promoted.QueuedAt.IsZero() || promoted.Trigger != queue.TriggerManual {
		s.t.Fatal("promotion lost original identity, age or urgency")
	}
	s.evidence(nil, nil, nil)
	s.reconcile()
	s.restart()
	s.reconcile()
	id := s.only(queue.Running).ID
	if id != waiting.ID {
		s.t.Fatal("replaced waiting run")
	}
	ids := []string{id}
	s.evidence(ids, nil, ids)
	if calls := s.issuer.Calls(); len(calls.Acquired) != 1 || len(calls.Released) != 0 || len(calls.Discarded) != 0 {
		s.t.Fatal("credential replaced or returned while running")
	}
	s.Finish(id, Success)
	stale, ok, err := s.runner.Finished(s.t.Context(), waiting.Name)
	if err != nil || !ok || stale.ID != id {
		s.t.Fatalf("missing completion: %v", err)
	}
	s.restart()
	s.reconcile()
	if counted, _ := s.runner.Settle(s.t.Context(), stale, true); counted {
		s.t.Fatal("stale settlement counted twice")
	}
	settled := s.only(queue.Finished)
	if settled.ID != id || !settled.Settled || settled.CleanupPending || settled.Failed {
		s.t.Fatal("stale settlement changed durable completion")
	}
	s.reconcile()
	s.evidence(ids, ids, nil)
	if calls := s.issuer.Calls(); !slices.Equal(calls.Acquired, calls.Released) || len(calls.Discarded) != 0 {
		s.t.Fatal("credential not returned exactly once")
	}
}
