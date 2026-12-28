//go:build linux || darwin

package runner_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

func damage(t *testing.T, dir, key, old, replacement string) {
	t.Helper()
	root, err := os.OpenRoot(filepath.Join(dir, "repos"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	path := key + ".json"
	data, err := root.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte(old)) != 1 {
		t.Fatalf("expected exactly one %q in saved record", old)
	}
	if err := root.WriteFile(path, bytes.Replace(data, []byte(old), []byte(replacement), 1), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDamagedWaitingRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, old, replacement string }{
		{"repository", repo, "example-org/App"},
		{"platform", "gitlab", "github"},
		{"endpoint", "https://forge.example", "https://other.example"},
		{"command", "worker", "helper"},
		{"missing checksum", `"Checksum"`, `"Missing"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := stateDir(t)
			spec := runner.Spec{Command: []string{"worker"}, Platform: vcs.Platform{Name: "gitlab", Endpoint: "https://forge.example", Deadline: time.Hour}}
			i := new(issuer)
			r := runner.New(open(t, dir), spec, i, func(context.Context, runner.Ticket, *os.File) error {
				t.Error("launched damaged record")
				return nil
			})
			run := waiting(t, r)
			damage(t, dir, run.Key, tc.old, tc.replacement)
			if _, started, err := r.Start(ctx, run, vcs.Credential{Value: "waiting-grant"}); err == nil || started || i.discarded != 1 {
				t.Error("did not reject damaged waiter and discard its credential")
			}
			if runs, err := r.List(ctx); err == nil || len(runs) != 0 {
				t.Error("listed damaged waiter")
			}
		})
	}
}

func TestStartRejectsModifiedObservation(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*job.Run){
		"repository": func(run *job.Run) { run.Repository = "example-org/App" },
		"key":        func(run *job.Run) { run.Key = "" },
		"state":      func(run *job.Run) { run.State = queue.Finished },
		"trigger":    func(run *job.Run) { run.Trigger = queue.TriggerManual },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			i := new(issuer)
			spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}
			r := runner.New(open(t, stateDir(t)), spec, i, func(context.Context, runner.Ticket, *os.File) error {
				t.Error("launched modified observation")
				return nil
			})
			run := waiting(t, r)
			change(&run)
			if _, started, err := r.Start(t.Context(), run, vcs.Credential{Value: "modified-grant"}); err == nil || started || i.discarded != 1 {
				t.Error("did not reject observation and discard its credential")
			}
		})
	}
}

func TestDamagedRunningRecordBlocksClaim(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := stateDir(t)
	store := open(t, dir)
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, Concurrency: 1}
	attempts, claims := 0, 0
	r := runner.New(store, spec, new(issuer), func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		attempts++
		if _, err := ticket.Claim(ctx, store); err != nil {
			return err
		}
		claims++
		return nil
	})
	first := waiting(t, r)
	if _, started, err := r.Start(ctx, first, vcs.Credential{Value: "first"}); err != nil || !started {
		t.Fatalf("first start: %v", err)
	}
	if _, err := r.Enqueue(ctx, "example-org/next", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 2 {
		t.Fatalf("list: %v", err)
	}
	damage(t, dir, first.Key, `"End":"0001-01-01T00:00:00Z"`, `"End":"2026-01-01T00:00:00Z"`)
	for _, run := range runs {
		if run.State == queue.Waiting {
			if _, started, err := r.Start(ctx, run, vcs.Credential{Value: "second"}); err == nil || started || claims != 1 {
				t.Error("damaged completion freed a slot")
			}
		}
	}
	if attempts != 2 {
		t.Fatalf("expected both claims to reach the capacity check, got %d", attempts)
	}
	if runs, err := r.List(ctx); err == nil || len(runs) != 0 {
		t.Error("listed damaged running record")
	}
}
