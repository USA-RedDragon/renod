package runner

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

func normalizedBoot(raw string) string {
	id := strings.ToLower(strings.TrimSpace(raw))
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return ""
	}
	hex := strings.ReplaceAll(id, "-", "")
	if len(hex) != 32 || strings.Trim(hex, "0123456789abcdef") != "" || strings.Trim(hex, "0") == "" {
		return ""
	}
	return id
}

// WorkerEvidence is published after a local process starts. Older supervisors only wrote IDs.
type WorkerEvidence struct {
	PID       int `json:"pid"`
	PGID      int `json:"pgid"`
	StartedAt time.Time
}

func (r *record) recoverRunning(root *os.Root, boot string) (bool, error) {
	t := r.ticket()
	// Evidence can still be in flight and never determines whether the run is active.
	var evidence WorkerEvidence
	if data, err := host.Read(root, t.Dir()+"/worker.json"); err == nil && json.Unmarshal(data, &evidence) == nil {
		r.StartedAt = evidence.StartedAt
	}
	lock, err := host.TryLock(root, t.lock())
	if errors.Is(err, host.ErrBusy) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer lock.Close()
	prior, current := normalizedBoot(r.Boot), normalizedBoot(boot)
	if prior == "" || current == "" || prior == current {
		proof, err := host.Read(root, t.Dir()+"/confirmed-stopped")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		if strings.TrimSpace(string(proof)) != t.Attempt {
			slog.Warn("Supervisor lost; run quarantined until operator confirms termination", "job", t.Name, "attempt", t.Attempt)
			return false, nil
		}
	}
	if err := host.Remove(root, t.Dir()+"/scratch"); err != nil {
		return false, err
	}
	r.End = time.Now().UTC()
	r.Failed = true
	r.Revision++
	return true, nil
}

type snapshot struct {
	boot    string
	runs    []job.Run
	unused  []vcs.Credential
	next    time.Time
	damaged map[string]bool
}

func (s *snapshot) wakeAt(at time.Time) {
	if s.next.IsZero() || at.Before(s.next) {
		s.next = at
	}
}

func (s *snapshot) refresh(root *os.Root, r *record) (bool, error) {
	switch r.state() {
	case queue.Waiting:
		if r.Attempt == "" {
			return false, nil
		}
		credential, err := r.abandon(root)
		if credential.Value != "" {
			s.unused = append(s.unused, credential)
		}
		return true, err
	case queue.Running:
		s.wakeAt(time.Now().Add(15 * time.Second))
		if len(r.Spec.External) > 0 {
			if time.Now().Before(r.Deadline) {
				s.wakeAt(r.Deadline)
			}
			return false, nil
		}
		return r.recoverRunning(root, s.boot)
	case queue.Finished:
		return false, nil
	}
	return false, errCorrupt
}

func (s *snapshot) load(root *os.Root, key string, h history) error {
	if h == nil {
		// A repository can have at most one active run. Trust only the file key.
		if s.damaged == nil {
			s.damaged = make(map[string]bool)
		}
		s.damaged[key] = true
		s.runs = append(s.runs, job.Run{Entry: queue.Entry{Key: key, State: queue.Running}})
		s.wakeAt(time.Now().Add(15 * time.Second))
		return nil
	}
	kept := h[:0]
	dirty := false
	for _, r := range h {
		if r.Settled {
			expires := r.End.Add(r.Spec.Retention)
			if !time.Now().Before(expires) {
				if err := host.Remove(root, r.ticket().Dir()); err != nil {
					return err
				}
				dirty = true
				continue
			}
			s.wakeAt(expires)
		}
		changed, err := s.refresh(root, r)
		if err != nil {
			return err
		}
		dirty = dirty || changed
		kept = append(kept, r)
		s.runs = append(s.runs, r.describe())
	}
	if dirty {
		return kept.save(root, key)
	}
	return nil
}

// scan passes nil history for a damaged record, never for an empty repository.
func scan(ctx context.Context, root *os.Root, visit func(string, history) error) error {
	files, err := fs.ReadDir(root.FS(), "repos")
	if err != nil {
		return err
	}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if id, staged := strings.CutPrefix(file.Name(), ".stage-"); staged && validID(id) && file.Type().IsRegular() {
			if err := host.Remove(root, "repos/"+file.Name()); err != nil {
				return err
			}
			continue
		}
		key, ok := strings.CutSuffix(file.Name(), ".json")
		if !ok || !file.Type().IsRegular() || !validKey(key) {
			return errCorrupt
		}
		h, err := read(root, key)
		if err != nil || len(h) == 0 {
			h = nil
		}
		if err := visit(key, h); err != nil {
			return err
		}
	}
	return nil
}

func (r *record) capacity(ctx context.Context, root *os.Root) error {
	slots := r.Spec.Concurrency
	target := hash(r.Repository)
	return scan(ctx, root, func(key string, h history) error {
		blocked := false
		if h == nil {
			slots--
			blocked = key == target
		}
		for _, active := range h {
			if active.state() == queue.Running {
				slots--
			}
			if key == target {
				run := active.describe()
				_, retry := run.NextRetry()
				blocked = blocked || run.State == queue.Running || run.PendingRerun || retry
			}
		}
		if slots <= 0 || blocked {
			return errors.New("dispatch plan no longer has capacity")
		}
		return nil
	})
}

func (q *Runner) warnDamaged(damaged map[string]bool) {
	q.warnMu.Lock()
	defer q.warnMu.Unlock()
	for key := range damaged {
		if !q.damaged[key] {
			slog.Warn("Unreadable host run history; reserving one slot until repaired", "key", key)
		}
	}
	q.damaged = damaged
}

// List is a leader operation. Fence unclaimed launches before computing capacity.
func (q *Runner) List(ctx context.Context) ([]job.Run, error) {
	s := snapshot{boot: q.boot}
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		if err := scan(ctx, root, func(key string, h history) error { return s.load(root, key, h) }); err != nil {
			return err
		}
		q.warnDamaged(s.damaged)
		var plan string
		for i, run := range s.runs {
			if run.State != queue.Waiting {
				continue
			}
			if plan == "" {
				plan = rand.Text()
				if err := host.Write(root, planFile, []byte(plan)); err != nil {
					return err
				}
			}
			ref, ok := run.Reference.(reference)
			if !ok {
				return errCorrupt
			}
			ref.Plan = plan
			s.runs[i].Reference = ref
		}
		return nil
	})
	for _, token := range s.unused {
		q.cleanup.Discard(ctx, token)
	}
	if err != nil {
		return nil, err
	}
	select {
	case <-q.timers:
	default:
	}
	select {
	case q.timers <- s.next:
	default:
	}
	return s.runs, nil
}

// Watch joins the filesystem watch and arms only the next expiry or active check.
func (q *Runner) Watch(ctx context.Context, changed func(job.Change)) {
	var watchers sync.WaitGroup
	watchers.Go(func() { q.store.Watch(ctx, func() { changed(job.Immediate) }) })
	defer watchers.Wait()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case at := <-q.timers:
			timer.Stop()
			if !at.IsZero() {
				timer.Reset(time.Until(at))
			}
		case <-timer.C:
			changed(job.Immediate)
		}
	}
}
