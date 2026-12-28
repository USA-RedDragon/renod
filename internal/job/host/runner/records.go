// Package runner implements the durable queue and attempt lifecycle on one host.
package runner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

// Spec freezes worker settings at enqueue; concurrency comes from the dispatching leader.
type Spec struct {
	Concurrency      int
	Command          []string
	Env              map[string]string
	Config           string
	Platform         vcs.Platform
	Retention        time.Duration
	External         json.RawMessage `json:",omitempty"`
	RetryOnRateLimit bool
}

// Ticket identifies one launch attempt, not just the reusable queue entry.
type Ticket struct{ Name, Attempt string }

// Dir is relative to the state root.
func (t Ticket) Dir() string { return "attempts/" + t.Attempt }

type record struct {
	ID, Repository, Attempt, Boot       string
	Revision                            uint64
	Trigger, Rerun                      queue.Trigger
	QueuedAt, Deadline, End             time.Time
	StartedAt, FinishedAt               time.Time `json:",omitzero"`
	Failed, Released, Consumed, Settled bool
	ClaimBlocked                        bool `json:",omitempty"`
	Retryable, RetryScheduled           bool
	RetryCount                          int       `json:",omitempty"`
	NotBefore                           time.Time `json:",omitzero"`
	Spec                                Spec
}

type reference struct {
	Ticket
	Revision uint64
	Deadline time.Time
	Plan     string
}

type history []*record

type storedRecord struct {
	Record   json.RawMessage
	Checksum string
}

func checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

var (
	errStale   = errors.New("stale run observation")
	errCorrupt = errors.New("invalid host run record")
)

func hash(repository string) string {
	return checksum([]byte(strings.ToLower(repository)))
}

func (r *record) ticket() Ticket { return Ticket{hash(r.Repository) + "." + r.ID, r.Attempt} }

func (r *record) state() queue.State {
	if !r.End.IsZero() {
		return queue.Finished
	}
	if !r.Deadline.IsZero() {
		return queue.Running
	}
	return queue.Waiting
}

func (r *record) describe() job.Run {
	ticket := r.ticket()
	return job.Run{
		Entry: queue.Entry{
			Key: hash(r.Repository), Trigger: r.Trigger, QueuedAt: r.QueuedAt, State: r.state(),
			PendingRerun: !r.End.IsZero() && !r.Consumed && r.Rerun != "",
		},
		ID: r.ID, Name: ticket.Name, Repository: r.Repository, Rerun: r.Rerun,
		StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
		Settled: r.Settled, CleanupPending: r.Consumed && !r.Settled,
		Failed: r.Failed, Retryable: r.Retryable, RetryCount: r.RetryCount, NotBefore: r.NotBefore,
		Reference: reference{Ticket: ticket, Revision: r.Revision, Deadline: r.Deadline},
	}
}

func (h history) find(name string) *record {
	for _, r := range h {
		if r.ticket().Name == name {
			return r
		}
	}
	return nil
}

func (h history) observed(run job.Run, state queue.State) (*record, error) {
	r := h.find(run.Name)
	ref, ok := run.Reference.(reference)
	ref.Plan = ""
	if !ok || r == nil || r.ID != run.ID || r.state() != state || r.describe().Reference != ref {
		return nil, errStale
	}
	return r, nil
}

func validID(id string) bool {
	return len(id) >= 26 && strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}

func (r *record) valid(key string) bool {
	if !validID(r.ID) || r.Revision == 0 || r.QueuedAt.IsZero() || hash(r.Repository) != key || r.Trigger == "" || r.Spec.Platform.Deadline <= 0 || r.Spec.Retention < 0 {
		return false
	}
	if !r.validRetry() || r.Attempt != "" && !validID(r.Attempt) || r.ClaimBlocked && (r.Attempt == "" || !r.Deadline.IsZero()) {
		return false
	}
	if r.Deadline.IsZero() {
		return r.End.IsZero() && r.Rerun == "" && !r.Failed && !r.Released && !r.Consumed && !r.Settled
	}
	if r.Attempt == "" {
		return false
	}
	if r.End.IsZero() {
		return !r.Failed && !r.Released && !r.Consumed && !r.Settled
	}
	return !r.Settled || r.Released && r.Consumed
}

func (r *record) validRetry() bool {
	if r.Trigger == queue.TriggerRetry {
		if !r.Spec.RetryOnRateLimit || r.RetryCount <= 0 || r.NotBefore.IsZero() {
			return false
		}
	} else if r.RetryCount != 0 || !r.NotBefore.IsZero() {
		return false
	}
	if !r.Retryable {
		return !r.RetryScheduled
	}
	return r.Spec.RetryOnRateLimit && r.Failed && r.End.Equal(r.FinishedAt) && r.completedBeforeDeadline()
}

func (r *record) completedBeforeDeadline() bool {
	return !r.StartedAt.IsZero() && !r.FinishedAt.IsZero() && !r.FinishedAt.Before(r.StartedAt) && r.FinishedAt.Before(r.Deadline)
}

func validKey(key string) bool {
	return len(key) == 64 && strings.Trim(key, "0123456789abcdef") == ""
}

func read(root *os.Root, key string) (history, error) {
	if !validKey(key) {
		return nil, errCorrupt
	}
	file := "repos/" + key + ".json"
	data, err := host.Read(root, file)
	if errors.Is(err, os.ErrNotExist) {
		return history{}, nil
	}
	if err != nil {
		return nil, err
	}
	var stored []storedRecord
	if json.Unmarshal(data, &stored) != nil || len(stored) == 0 {
		return nil, fmt.Errorf("%w: %s", errCorrupt, file)
	}
	h := make(history, len(stored))
	seen := map[string]bool{}
	for i, item := range stored {
		r := new(record)
		if item.Checksum != checksum(item.Record) || json.Unmarshal(item.Record, r) != nil || !r.valid(key) || seen[r.ID] {
			return nil, fmt.Errorf("%w: %s", errCorrupt, file)
		}
		h[i] = r
		seen[r.ID] = true
	}
	return h, nil
}

func (h history) save(root *os.Root, key string) error {
	file := "repos/" + key + ".json"
	if len(h) == 0 {
		return host.Remove(root, file)
	}
	stored := make([]storedRecord, len(h))
	for i, r := range h {
		data, err := json.Marshal(r)
		if err != nil {
			return err
		}
		stored[i] = storedRecord{Record: data, Checksum: checksum(data)}
	}
	data, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	return host.Write(root, file, data)
}

func (q *Runner) update(ctx context.Context, key string, change func(*os.Root, history) (history, error)) error {
	return q.store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, key)
		if err != nil {
			return err
		}
		next, err := change(root, h)
		if err != nil || next == nil {
			return err
		}
		return next.save(root, key)
	})
}

// Enqueue applies the queue decision while holding the cross-process state lock.
func (q *Runner) Enqueue(ctx context.Context, repository string, trigger queue.Trigger, previous *job.Run) (queue.Outcome, error) {
	outcome := queue.AlreadyQueued
	err := q.update(ctx, hash(repository), func(_ *os.Root, h history) (history, error) {
		if trigger == queue.TriggerRetry {
			next := q.enqueueRetry(h, previous)
			if next != nil {
				outcome = queue.Queued
			}
			return next, nil
		}
		if previous != nil && !slices.ContainsFunc(h, func(r *record) bool { return r.ID == previous.ID && !r.Consumed && r.state() == queue.Finished }) {
			return nil, nil
		}
		entries := make([]queue.Entry, len(h))
		for i, r := range h {
			entries[i] = r.describe().Entry
		}
		var index int
		outcome, index = queue.Decide(entries, trigger)
		if outcome == queue.Queued {
			return append(h, &record{ID: rand.Text(), Revision: 1, Repository: repository, Trigger: trigger, QueuedAt: time.Now().UTC(), Spec: q.spec}), nil
		}
		if index < 0 {
			return nil, nil
		}
		r := h[index]
		if outcome == queue.Rerun {
			if r.Rerun == trigger {
				return nil, nil
			}
			r.Rerun = trigger
		} else {
			if r.Trigger == queue.TriggerRetry {
				// An enqueue-only client can fence a staged retry but cannot revoke its token.
				r.ClaimBlocked = r.Attempt != ""
				r.QueuedAt = time.Now().UTC()
				r.RetryCount, r.NotBefore = 0, time.Time{}
			}
			r.Trigger = trigger
		}
		r.Revision++
		return h, nil
	})
	return outcome, err
}

func (q *Runner) enqueueRetry(h history, previous *job.Run) history {
	if previous == nil || len(h) == 0 || !q.spec.RetryOnRateLimit {
		return nil
	}
	r := h[len(h)-1]
	if r.RetryScheduled || r.ID != previous.ID || r.ticket().Name != previous.Name {
		return nil
	}
	at, ok := r.describe().NextRetry()
	if !ok {
		return nil
	}
	// Publish the successor and its deduplication marker in the same history write.
	r.RetryScheduled = true
	return append(h, &record{
		ID: rand.Text(), Revision: 1, Repository: r.Repository, Trigger: queue.TriggerRetry, QueuedAt: time.Now().UTC(), Spec: q.spec,
		RetryCount: r.RetryCount + 1, NotBefore: at.UTC(),
	})
}

// Finished looks up a completion again before cleanup and rerun consumption.
func (q *Runner) Finished(ctx context.Context, name string) (job.Run, bool, error) {
	run, err := q.Lookup(ctx, name)
	if err != nil || run.ID == "" || run.State != queue.Finished || run.Settled {
		return job.Run{}, false, err
	}
	return run, true, nil
}

// Lookup returns a single observation without fencing other in-flight starts.
func (q *Runner) Lookup(ctx context.Context, name string) (job.Run, error) {
	key, _, _ := strings.Cut(name, ".")
	var run job.Run
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, key)
		if err != nil {
			return err
		}
		if r := h.find(name); r != nil {
			run = r.describe()
		}
		return nil
	})
	return run, err
}
