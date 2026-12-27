// Package sweep queues a run for every repository on a timer.
package sweep

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
)

// Lister lists the repositories the GitHub App can access. It may return some
// repositories together with an error.
type Lister interface {
	Repositories(ctx context.Context) ([]github.Repository, error)
}

// Sweeper queues a run for every selected repository.
type Sweeper struct {
	lister  Lister
	filter  *filter.Filter
	enqueue func(ctx context.Context, fullName string) error
	metrics *metrics.Metrics
}

// New returns a sweeper that passes each selected repository to enqueue.
func New(lister Lister, f *filter.Filter, enqueue func(ctx context.Context, fullName string) error, m *metrics.Metrics) *Sweeper {
	return &Sweeper{lister: lister, filter: f, enqueue: enqueue, metrics: m}
}

// Sweep queues every selected repository once.
func (s *Sweeper) Sweep(ctx context.Context) error {
	repos, err := s.lister.Repositories(ctx)
	errs := []error{err}
	selected := 0
	for _, repo := range repos {
		if ctx.Err() != nil {
			break
		}
		if !s.filter.Match(repo) {
			continue
		}
		selected++
		if err := s.enqueue(ctx, repo.FullName); err != nil {
			errs = append(errs, fmt.Errorf("queue %s: %w", repo.FullName, err))
		}
	}
	if err := errors.Join(append(errs, ctx.Err())...); err != nil {
		s.metrics.Sweeps.WithLabelValues("failure").Inc()
		return err
	}
	s.metrics.Sweeps.WithLabelValues("success").Inc()
	s.metrics.Repositories.Set(float64(selected))
	slog.Info("Sweep finished", "repositories", selected)
	return nil
}

// Run sweeps at once and then once per interval until ctx ends.
func (s *Sweeper) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := s.Sweep(ctx); err != nil && ctx.Err() == nil {
			slog.Error("Sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
