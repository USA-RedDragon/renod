//go:build linux || darwin

package host

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/fsnotify/fsnotify"
)

// Lead holds the lock until work returns, including any shutdown drain.
func (s *Store) Lead(ctx context.Context, m *metrics.Metrics, work func(context.Context)) {
	for ctx.Err() == nil {
		err := s.term(ctx, m, work)
		if err == nil {
			return
		}
		if !errors.Is(err, ErrBusy) {
			slog.Error("Cannot acquire host leadership", "error", err)
		}
		var jitter [1]byte
		_, _ = rand.Read(jitter[:])
		select {
		case <-ctx.Done():
			return
		case <-time.After((250 + time.Duration(jitter[0])) * time.Millisecond):
		}
	}
}

func (s *Store) term(ctx context.Context, m *metrics.Metrics, work func(context.Context)) error {
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	f, err := lockFile(root, leaderLock, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := flock(f); err != nil {
		return err
	}
	if err := s.validate(root); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	m.Leader.Set(1)
	defer m.Leader.Set(0)
	defer m.Running.Set(0)
	defer m.Queued.Set(0)
	defer m.Repositories.Set(0)
	defer m.CredentialReleasesPending.Set(0)
	defer m.TransientCredentialReleasesPending.Set(0)
	work(ctx)
	return nil
}

func (s *Store) Watch(ctx context.Context, changed func()) {
	for ctx.Err() == nil {
		err := watch(ctx, filepath.Join(s.dir, repos), changed)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("Reconnecting host watch", "error", err)
		changed()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func watch(ctx context.Context, dir string, changed func()) error {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer func() {
		// On kqueue Close signals the reader; wait for it to stop.
		_ = w.Close()
		for range w.Events {
		}
	}()
	if err := w.Add(dir); err != nil {
		return err
	}
	changed()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-w.Errors:
			return err
		case event, ok := <-w.Events:
			if !ok || event.Name == dir && event.Has(fsnotify.Remove|fsnotify.Rename) {
				return fsnotify.ErrClosed
			}
			if filepath.Ext(event.Name) == ".json" && event.Has(fsnotify.Create|fsnotify.Remove|fsnotify.Rename|fsnotify.Write) {
				changed()
			}
		}
	}
}
