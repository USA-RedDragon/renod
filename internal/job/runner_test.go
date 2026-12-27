package job_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

type memory struct {
	runs     []job.Run
	attempts []string
	failure  error
	changed  func(job.Change)
}

func (m *memory) Enqueue(_ context.Context, repo string, trigger queue.Trigger, previous *job.Run) (queue.Outcome, error) {
	if previous != nil && !slices.ContainsFunc(m.runs, func(r job.Run) bool { return r.ID == previous.ID && !r.Settled }) {
		return queue.AlreadyQueued, nil
	}
	for i, r := range m.runs {
		if r.Repository != repo {
			continue
		}
		outcome, index := queue.Decide([]queue.Entry{r.Entry}, trigger)
		if index >= 0 {
			if outcome == queue.Rerun {
				m.runs[i].Rerun = trigger
			} else {
				m.runs[i].Trigger = trigger
			}
		}
		if outcome != queue.Queued {
			return outcome, nil
		}
	}
	id := strconv.Itoa(len(m.runs))
	m.runs = append(m.runs, job.Run{ID: id, Name: id, Repository: repo, Entry: queue.Entry{Key: repo, Trigger: trigger, State: queue.Waiting}})
	return queue.Queued, nil
}

func (m *memory) List(context.Context) ([]job.Run, error) { return slices.Clone(m.runs), nil }

func (m *memory) Acquire(_ context.Context, repo string) (vcs.Credential, error) {
	return vcs.Credential{Value: repo}, nil
}

func (m *memory) Start(_ context.Context, r job.Run, c vcs.Credential) (job.Run, bool, error) {
	m.attempts = append(m.attempts, c.Value)
	if m.failure != nil {
		return job.Run{}, false, m.failure
	}
	for i := range m.runs {
		if m.runs[i].ID == r.ID {
			m.runs[i].State = queue.Running
			return m.runs[i], true, nil
		}
	}
	return job.Run{}, false, errors.New("missing run")
}

func (m *memory) Drop(_ context.Context, r job.Run) error {
	m.runs = slices.DeleteFunc(m.runs, func(other job.Run) bool { return other.ID == r.ID })
	return nil
}

func (m *memory) Finished(_ context.Context, name string) (job.Run, bool, error) {
	for _, r := range m.runs {
		if r.Name == name && r.State == queue.Finished && !r.Settled {
			return r, true, nil
		}
	}
	return job.Run{}, false, nil
}

func (m *memory) Cleanup(context.Context, job.Run, time.Time) error { return nil }

func (m *memory) Settle(_ context.Context, r job.Run, pending bool) (bool, error) {
	for i := range m.runs {
		if m.runs[i].ID == r.ID {
			m.runs[i].Settled = !pending
			m.runs[i].PendingRerun = false
			m.runs[i].CleanupPending = pending
			return true, nil
		}
	}
	return false, nil
}

func (m *memory) Watch(ctx context.Context, changed func(job.Change)) {
	m.changed = changed
	<-ctx.Done()
}

func TestRunnerLoop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const a, b = "example-org/a", "example-org/b"
		m := &memory{failure: job.ErrStartUnknown}
		_, _ = m.Enqueue(t.Context(), a, queue.TriggerSchedule, nil)
		_, _ = m.Enqueue(t.Context(), b, queue.TriggerWebhook, nil)
		controller := job.New(m, m, 1, metrics.New(prometheus.NewRegistry()))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var last error
		resume := make(chan struct{})
		go controller.Run(ctx, func(err error) {
			last = err
			if errors.Is(err, job.ErrStartUnknown) {
				select {
				case <-ctx.Done():
				case <-resume:
				}
			}
		})
		synctest.Wait()
		if !errors.Is(last, job.ErrStartUnknown) || !slices.Equal(m.attempts, []string{b}) {
			t.Fatalf("ambiguous start: %v, %v", last, m.attempts)
		}
		m.failure = nil
		close(resume)
		time.Sleep(time.Minute)
		synctest.Wait()
		if last != nil || !slices.Equal(m.attempts, []string{b, b}) {
			t.Fatalf("retry: %v, %v", last, m.attempts)
		}
		if got, err := controller.Enqueue(ctx, b, queue.TriggerManual); err != nil || got != queue.Rerun {
			t.Fatalf("rerun: %s %v", got, err)
		}
		synctest.Wait()
		m.runs[1].State = queue.Finished
		m.runs[1].PendingRerun = true
		m.changed(job.Immediate)
		synctest.Wait()
		if !m.runs[1].Settled || !slices.Equal(m.attempts, []string{b, b, b}) {
			t.Fatalf("completion: %+v %v", m.runs, m.attempts)
		}
		m.runs[2].State = queue.Finished
		m.changed(job.Immediate)
		synctest.Wait()
		if !slices.Equal(m.attempts, []string{b, b, b, a}) {
			t.Errorf("lost queued run: %v", m.attempts)
		}
	})
}
