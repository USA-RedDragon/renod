package docker

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
)

func (q *Runner) confirmRemoved(ctx context.Context, t runner.Ticket, id string) error {
	if err := q.checkEngine(ctx); err != nil {
		return err
	}
	items, err := q.engine.List(ctx, q.filter())
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.ID == id || item.Labels[attemptLabel] == t.Attempt {
			return errors.New("container still in inventory")
		}
	}
	return q.checkEngine(ctx)
}

func (q *Runner) collect(ctx context.Context) error {
	items, err := q.engine.List(ctx, q.filter())
	if err != nil {
		return err
	}
	var errs []error
	for _, item := range items {
		if err := q.collectOne(ctx, item); err != nil && !errors.Is(err, ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Attempt directories survive settlement through retention. Their absence
// fences even a delayed create: it can no longer receive a grant.
func (q *Runner) collectOne(ctx context.Context, item Summary) error {
	attempt := item.Labels[attemptLabel]
	if len(attempt) < 26 || strings.Trim(attempt, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") != "" {
		return errors.New("invalid container attempt")
	}
	t := runner.Ticket{Name: item.Labels[repositoryLabel] + "." + item.Labels[runLabel], Attempt: attempt}
	err := q.store.WithLock(ctx, func(root *os.Root) error { _, err := root.Lstat(t.Dir()); return err })
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	c, err := q.inspect(ctx, t, item.ID)
	if err != nil {
		return err
	}
	if c.State.Running || c.State.Paused {
		if _, err := q.terminate(ctx, t, item.ID); err != nil {
			return err
		}
	}
	return q.engine.Remove(ctx, item.ID)
}
