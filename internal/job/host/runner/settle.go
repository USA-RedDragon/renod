package runner

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// A waiting attempt cannot claim without its token. Removing the attempt first
// fences even a helper stalled just before taking the state lock.
func (r *record) abandon(root *os.Root) (vcs.Credential, error) {
	if r.Attempt == "" {
		return vcs.Credential{}, nil
	}
	t := r.ticket()
	credential, err := t.readToken(root)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return vcs.Credential{}, err
	}
	if err := host.Remove(root, t.Dir()); err != nil {
		return vcs.Credential{}, err
	}
	r.Attempt = ""
	r.Revision++
	return credential, nil
}

func (q *Runner) Drop(ctx context.Context, run job.Run) error {
	var unused vcs.Credential
	err := q.update(ctx, hash(run.Repository), func(root *os.Root, h history) (history, error) {
		r, err := h.observed(run, queue.Waiting)
		if err != nil {
			return nil, err
		}
		unused, err = r.abandon(root)
		if err != nil {
			return nil, err
		}
		return slices.DeleteFunc(h, func(other *record) bool { return r == other }), nil
	})
	if unused.Value != "" {
		q.cleanup.Discard(ctx, unused)
	}
	return err
}

// Consuming a rerun advances the revision while a revoke may be in flight.
// Only the same immutable, finished attempt can own that credential.
func (h history) completedAttempt(run job.Run) (*record, error) {
	t, _, ok := Attempt(run)
	r := h.find(run.Name)
	if !ok || r == nil || r.ID != run.ID || r.ticket() != t || r.state() != queue.Finished {
		return nil, errStale
	}
	return r, nil
}

// Cleanup records a successful release before unlinking. On restart a missing
// credential is safe only after this marker has reached disk.
func (q *Runner) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	key := hash(run.Repository)
	var token vcs.Credential
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, key)
		if err != nil {
			return err
		}
		r, err := h.completedAttempt(run)
		if err != nil {
			return err
		}
		if r.Released {
			return nil
		}
		token, err = r.ticket().readToken(root)
		return err
	})
	if err != nil {
		return err
	}
	if token.Value != "" {
		release, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		if err := q.cleanup.Release(release, token); err != nil {
			return err
		}
	}
	return q.store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, key)
		if err != nil {
			return err
		}
		r, err := h.completedAttempt(run)
		if err != nil {
			return err
		}
		t := r.ticket()
		current, err := t.readToken(root)
		if r.Released && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !r.Released {
			if current != token {
				return errStale
			}
			r.Released = true
			if err := h.save(root, key); err != nil {
				return err
			}
		}
		return host.Remove(root, t.token())
	})
}

func (q *Runner) Settle(ctx context.Context, run job.Run, pending bool) (bool, error) {
	first := false
	err := q.update(ctx, hash(run.Repository), func(root *os.Root, h history) (history, error) {
		r, err := h.observed(run, queue.Finished)
		if err != nil {
			return nil, err
		}
		if r.Settled || r.Consumed && pending {
			return nil, nil
		}
		if !pending {
			if !r.Released {
				return nil, errors.New("credential not released")
			}
			if _, err := root.Lstat(r.ticket().token()); !errors.Is(err, os.ErrNotExist) {
				return nil, errors.New("credential removal not confirmed")
			}
		}
		first = !r.Consumed
		r.Consumed = true
		r.Settled = !pending
		r.Revision++
		return h, nil
	})
	return first && err == nil, err
}
