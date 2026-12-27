package sweep_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/sweep"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	repoA     = "example-org/a"
	ownerGlob = "example-org/*"
)

type lister struct {
	repos []vcs.Repository
	err   error
	calls atomic.Int32
}

func (l *lister) Repositories(context.Context) ([]vcs.Repository, error) {
	l.calls.Add(1)
	return l.repos, l.err
}

func TestSweepContinuesAfterErrors(t *testing.T) {
	t.Parallel()
	listErr, queueErr := errors.New("list"), errors.New("queue")
	l := &lister{err: listErr, repos: []vcs.Repository{
		{FullName: repoA},
		{FullName: "example-org/old", Archived: true},
		{FullName: "mallory/b"},
		{FullName: "example-org/c"},
	}}
	var got []string
	s := sweep.New(l, filter.New([]string{ownerGlob}, true), func(_ context.Context, name string) error {
		got = append(got, name)
		if name == repoA {
			return queueErr
		}
		return nil
	}, metrics.New(prometheus.NewRegistry()))
	err := s.Sweep(t.Context())
	if !errors.Is(err, listErr) || !errors.Is(err, queueErr) {
		t.Errorf("got %v, want both errors", err)
	}
	if want := []string{repoA, "example-org/c"}; !slices.Equal(got, want) {
		t.Errorf("queued %q, want %q", got, want)
	}
}

func TestSweepStopsOnCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l := &lister{repos: []vcs.Repository{{FullName: repoA}, {FullName: "example-org/b"}}}
	var attempted []string
	s := sweep.New(l, filter.New([]string{ownerGlob}, true), func(_ context.Context, name string) error {
		attempted = append(attempted, name)
		cancel()
		return nil
	}, metrics.New(prometheus.NewRegistry()))
	if err := s.Sweep(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want context cancellation", err)
	}
	if want := []string{repoA}; !slices.Equal(attempted, want) {
		t.Errorf("attempted %q, want %q", attempted, want)
	}
}

func TestRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := &lister{}
		s := sweep.New(l, filter.New(nil, true), nil, metrics.New(prometheus.NewRegistry()))
		ctx, cancel := context.WithCancel(t.Context())
		go s.Run(ctx, time.Hour)
		synctest.Wait()
		if got := l.calls.Load(); got != 1 {
			t.Errorf("%d sweeps at startup, want 1", got)
		}
		time.Sleep(2*time.Hour + time.Minute)
		synctest.Wait()
		if got := l.calls.Load(); got != 3 {
			t.Errorf("%d sweeps after two hours, want 3", got)
		}
		cancel()
		synctest.Wait()
	})
}
