package runner

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

// Launch starts a supervisor with a duplicate of the held attempt lock.
type Launch func(context.Context, Ticket, *os.File) error

// Runner shares a durable store with other servers, supervisors and CLI clients.
type Runner struct {
	boot    string
	store   *host.Store
	spec    Spec
	cleanup vcs.CredentialCleanup
	launch  Launch
	timers  chan time.Time
	warnMu  sync.Mutex
	damaged map[string]bool
}

func New(store *host.Store, spec Spec, cleanup vcs.CredentialCleanup, launch Launch) *Runner {
	return &Runner{boot: bootID(), store: store, spec: spec, cleanup: cleanup, launch: launch, timers: make(chan time.Time, 1)}
}

type secret struct {
	Ticket
	Credential vcs.Credential
}

func (t Ticket) token() string { return t.Dir() + "/credential.json" }
func (t Ticket) lock() string  { return t.Dir() + "/attempt.lock" }

func (t Ticket) readToken(root *os.Root) (vcs.Credential, error) {
	data, err := host.Read(root, t.token())
	if err != nil {
		return vcs.Credential{}, err
	}
	var s secret
	if json.Unmarshal(data, &s) != nil || s.Ticket != t || s.Credential.Value == "" {
		return vcs.Credential{}, errors.New("invalid credential or foreign attempt")
	}
	return s.Credential, nil
}

const planFile = "dispatch-plan"

func (q *Runner) stage(root *os.Root, h history, run job.Run, credential vcs.Credential) (Ticket, *os.File, error) {
	r := h.find(run.Name)
	ref, ok := run.Reference.(reference)
	if !ok || r == nil || r.state() != queue.Waiting || r.Attempt != "" || time.Now().Before(r.NotBefore) {
		return Ticket{}, nil, errStale
	}
	plan, err := host.Read(root, planFile)
	if err != nil || ref.Plan == "" || string(plan) != ref.Plan {
		return Ticket{}, nil, errors.Join(errStale, err)
	}
	ref.Plan = ""
	if ref.Revision+1 == r.Revision && run.Trigger == queue.TriggerSchedule && r.Trigger != run.Trigger {
		ref.Revision++
		run.Trigger = r.Trigger
	}
	run.Reference = ref
	if run != r.describe() {
		return Ticket{}, nil, errStale
	}
	r.Spec.Concurrency = max(1, q.spec.Concurrency)
	r.Attempt = rand.Text()
	r.Revision++
	t := r.ticket()
	if err := h.save(root, hash(r.Repository)); err != nil {
		return Ticket{}, nil, err
	}
	if err := host.Mkdir(root, t.Dir()); err != nil {
		return Ticket{}, nil, err
	}
	data, err := json.Marshal(secret{t, credential})
	if err != nil {
		return Ticket{}, nil, err
	}
	if err := host.Write(root, t.token(), data); err != nil {
		return Ticket{}, nil, err
	}
	lock, err := host.TryLock(root, t.lock())
	return t, lock, err
}

// Start takes ownership before launch. The claim, not the acknowledgment, is authoritative.
func (q *Runner) Start(ctx context.Context, run job.Run, credential vcs.Credential) (job.Run, bool, error) {
	var ticket Ticket
	var lock *os.File
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, hash(run.Repository))
		if err != nil {
			return err
		}
		ticket, lock, err = q.stage(root, h, run, credential)
		return err
	})
	if lock != nil {
		defer lock.Close()
	}
	if err != nil {
		q.cleanup.Discard(ctx, credential)
		return job.Run{}, false, err
	}
	startCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	launchErr := q.launch(startCtx, ticket, lock)
	resolve, cancelResolve := context.WithTimeout(context.WithoutCancel(ctx), job.CleanupBudget)
	defer cancelResolve()
	var confirmed job.Run
	var unused vcs.Credential
	err = q.update(resolve, hash(run.Repository), func(root *os.Root, h history) (history, error) {
		r := h.find(ticket.Name)
		if r == nil || r.ticket() != ticket {
			return nil, errStale
		}
		if r.state() != queue.Waiting {
			confirmed = r.describe()
			return nil, nil
		}
		token, err := r.abandon(root)
		if err != nil {
			return nil, err
		}
		unused = token
		return h, nil
	})
	if err != nil {
		return job.Run{}, false, errors.Join(job.ErrStartUnknown, launchErr, err)
	}
	if confirmed.ID != "" {
		return confirmed, true, nil
	}
	if unused.Value != "" {
		q.cleanup.Discard(ctx, unused)
	}
	return job.Run{}, false, errors.Join(errors.New("supervisor did not claim attempt"), launchErr)
}

// Execution is returned only to the supervisor that durably claimed the ticket.
type Execution struct {
	Spec
	Repository string
	Credential vcs.Credential
	Deadline   time.Time
}

func (t Ticket) transition(ctx context.Context, store *host.Store, from queue.State, apply func(*os.Root, *record) error) error {
	return t.access(ctx, store, from, true, apply)
}

func (t Ticket) access(ctx context.Context, store *host.Store, from queue.State, write bool, apply func(*os.Root, *record) error) error {
	key, _, _ := strings.Cut(t.Name, ".")
	return store.WithLock(ctx, func(root *os.Root) error {
		h, err := read(root, key)
		if err != nil {
			return err
		}
		r := h.find(t.Name)
		if r == nil || r.ticket() != t || t.Attempt == "" || r.state() != from || r.ClaimBlocked {
			return errStale
		}
		if err := apply(root, r); err != nil || !write {
			return err
		}
		r.Revision++
		return h.save(root, key)
	})
}

func (t Ticket) Claim(ctx context.Context, store *host.Store) (Execution, error) {
	return t.claim(ctx, store, bootID())
}

func (t Ticket) claim(ctx context.Context, store *host.Store, boot string) (Execution, error) {
	var execution Execution
	err := t.transition(ctx, store, queue.Waiting, func(root *os.Root, r *record) error {
		if time.Now().Before(r.NotBefore) {
			return errStale
		}
		if err := r.capacity(ctx, root); err != nil {
			return err
		}
		credential, err := t.readToken(root)
		if err != nil {
			return err
		}
		r.Boot = normalizedBoot(boot)
		r.Deadline = time.Now().UTC().Add(r.Spec.Platform.Deadline)
		execution = Execution{r.Spec, r.Repository, credential, r.Deadline}
		return nil
	})
	if err != nil {
		return Execution{}, err
	}
	return execution, nil
}

// Finish merges the result with any rerun requested during execution.
func (t Ticket) Finish(ctx context.Context, store *host.Store, failed bool) error {
	return t.FinishAt(ctx, store, failed, time.Time{}, time.Time{})
}

// FinishAt records observed worker times. Only the retention clock falls back to now.
func (t Ticket) FinishAt(ctx context.Context, store *host.Store, failed bool, started, finished time.Time) error {
	return t.finishAt(ctx, store, failed, false, started, finished)
}

// FinishRateLimitedAt records a trusted rate-limit exit, applying the frozen retry policy.
func (t Ticket) FinishRateLimitedAt(ctx context.Context, store *host.Store, started, finished time.Time) error {
	return t.finishAt(ctx, store, true, true, started, finished)
}

func (t Ticket) finishAt(ctx context.Context, store *host.Store, failed, rateLimited bool, started, finished time.Time) error {
	return t.transition(ctx, store, queue.Running, func(_ *os.Root, r *record) error {
		r.StartedAt, r.FinishedAt = started.UTC(), finished.UTC()
		r.End = r.FinishedAt
		now := time.Now().UTC()
		if r.End.IsZero() || r.End.After(now) {
			r.End = now
		}
		r.Failed = failed
		r.Retryable = rateLimited && r.Spec.RetryOnRateLimit && r.End.Equal(r.FinishedAt) && r.completedBeforeDeadline()
		return nil
	})
}
