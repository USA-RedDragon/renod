package job

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

const cleanupParallelism = 8

type cleanupResult struct {
	run Run
	err error
}

type cleanups struct {
	active    map[string]bool
	attempted map[string]bool
	cursor    string
	results   chan cleanupResult
	ready     chan struct{}
	workers   sync.WaitGroup
}

func newCleanups(once bool) *cleanups {
	c := &cleanups{
		active:  make(map[string]bool, cleanupParallelism),
		results: make(chan cleanupResult, cleanupParallelism),
		ready:   make(chan struct{}, 1),
	}
	if once {
		c.attempted = make(map[string]bool)
	}
	return c
}

func (c *cleanups) launch(ctx context.Context, q *Controller, runs []Run) {
	free := cleanupParallelism - len(c.active)
	if free == 0 || ctx.Err() != nil {
		return
	}
	now := time.Now()
	var due []int
	for i := range runs {
		run := &runs[i]
		if run.State == queue.Finished && !run.Settled && !c.active[run.ID] && !c.attempted[run.ID] && !now.Before(q.retryAt[run.ID]) {
			due = append(due, i)
		}
	}
	if len(due) == 0 {
		return
	}
	slices.SortFunc(due, func(i, j int) int { return cmp.Compare(runs[i].ID, runs[j].ID) })
	first := sort.Search(len(due), func(i int) bool { return runs[due[i]].ID > c.cursor })
	for offset := range min(free, len(due)) {
		run := runs[due[(first+offset)%len(due)]]
		c.cursor = run.ID
		c.active[run.ID] = true
		if c.attempted != nil {
			c.attempted[run.ID] = true
		}
		c.workers.Go(func() {
			attempt, cancel := context.WithTimeout(ctx, CleanupBudget)
			defer cancel()
			deadline, _ := attempt.Deadline()
			err := q.runner.Cleanup(attempt, run, deadline)
			if err != nil {
				q.recordCleanupFailure(ctx, err)
			}
			c.results <- cleanupResult{run: run, err: err}
			select {
			case c.ready <- struct{}{}:
			default:
			}
		})
	}
}

func (c *cleanups) finish(ctx context.Context, q *Controller) error {
	select {
	case <-c.ready:
	default:
	}
	var errs []error
	for len(c.results) > 0 && ctx.Err() == nil {
		result := <-c.results
		delete(c.active, result.run.ID)
		if err := q.finishCleanup(ctx, result); err != nil {
			q.retryAt[result.run.ID] = time.Now().Add(startBackoff)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (q *Controller) finishCleanup(ctx context.Context, result cleanupResult) error {
	run, ok, err := q.runner.Finished(ctx, result.run.Name)
	if err != nil || !ok || run.ID != result.run.ID || (result.err != nil && run.CleanupPending) {
		return errors.Join(result.err, err)
	}
	return errors.Join(result.err, q.settle(ctx, run, result.err != nil))
}
