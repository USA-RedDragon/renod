//go:build linux || darwin

package host_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	releaseFile  = "releases.json"
	deadline     = "2100-01-01T00:00:00.123456789Z"
	privateValue = "private"
	wire         = `[{"value":"private","expires_by":"2100-01-01T00:00:00.123456789Z"}]`
)

func pending(t *testing.T, s vcs.ReleaseStore, want ...vcs.Credential) {
	t.Helper()
	got, err := s.PendingReleases(t.Context())
	must(t, err)
	if !slices.Equal(got, want) {
		t.Fatal("unexpected pending credentials")
	}
}

func TestReleasePersistence(t *testing.T) {
	t.Parallel()
	dir := directory(t)
	path := filepath.Join(dir, releaseFile)
	s := open(t, dir)
	ctx := t.Context()
	pending(t, s)
	must(t, s.UpdateReleases(ctx, nil, nil))
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("created file for empty update")
	}
	a := vcs.Credential{Value: privateValue, ExpiresBy: deadline}
	b := vcs.Credential{Value: privateValue, ExpiresBy: "2101-01-01T00:00:00Z"}
	must(t, s.UpdateReleases(ctx, []vcs.Credential{a, a, b}, []vcs.Credential{b}))
	pending(t, open(t, dir), a)
	data, err := os.ReadFile(path)
	must(t, err)
	before, err := os.Stat(path)
	must(t, err)
	if before.Mode() != 0600 || string(data) != wire {
		t.Fatal("wrong release format or permissions")
	}
	must(t, s.UpdateReleases(ctx, []vcs.Credential{b}, []vcs.Credential{a}))
	after, err := os.Stat(path)
	must(t, err)
	if os.SameFile(before, after) || after.Mode() != 0600 {
		t.Fatal("expected private atomic replacement")
	}
	pending(t, open(t, dir), b)
	must(t, s.UpdateReleases(ctx, nil, []vcs.Credential{b}))
	pending(t, open(t, dir))
}

func TestReleaseExpiry(t *testing.T) {
	t.Parallel()
	dir := directory(t)
	s := open(t, dir)
	expired := vcs.Credential{Value: privateValue, ExpiresBy: "2000-01-01T00:00:00Z"}
	must(t, os.WriteFile(filepath.Join(dir, releaseFile), []byte(strings.Replace(wire, deadline, expired.ExpiresBy, 1)), 0600))
	pending(t, s, expired)
	must(t, s.UpdateReleases(t.Context(), []vcs.Credential{expired}, nil))
	pending(t, s)
}

func TestReleaseConcurrentUpdates(t *testing.T) {
	t.Parallel()
	dir := directory(t)
	first, second := open(t, dir), open(t, dir)
	old := vcs.Credential{Value: "old", ExpiresBy: deadline}
	a := vcs.Credential{Value: "first", ExpiresBy: deadline}
	b := vcs.Credential{Value: "second", ExpiresBy: deadline}
	ctx := t.Context()
	must(t, first.UpdateReleases(ctx, []vcs.Credential{old}, nil))
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		results <- first.UpdateReleases(ctx, []vcs.Credential{a}, []vcs.Credential{old})
	}()
	go func() {
		<-start
		results <- second.UpdateReleases(ctx, []vcs.Credential{b}, nil)
	}()
	close(start)
	must(t, errors.Join(<-results, <-results))
	got, err := open(t, dir).PendingReleases(ctx)
	must(t, err)
	if len(got) != 2 || !slices.Contains(got, a) || !slices.Contains(got, b) {
		t.Fatal("lost a concurrent change")
	}
}

func TestReleaseMalformed(t *testing.T) {
	t.Parallel()
	for name, data := range map[string]string{
		"truncated":    wire[:len(wire)-1],
		"null":         "null",
		"unknown":      strings.Replace(wire, "{", `{"private":true,`, 1),
		"duplicate":    strings.Replace(wire, "{", `{"value":"extra",`, 1),
		"empty":        strings.Replace(wire, privateValue, "", 1),
		"deadline":     strings.Replace(wire, deadline, privateValue, 1),
		"oversize":     strings.Replace(wire, privateValue, strings.Repeat("x", 1<<20), 1),
		"noncanonical": wire + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := directory(t)
			s := open(t, dir)
			path := filepath.Join(dir, releaseFile)
			must(t, os.WriteFile(path, []byte(data), 0600))
			got, err := s.PendingReleases(t.Context())
			if len(got) != 0 || err == nil || strings.Contains(err.Error(), privateValue) {
				t.Fatal("unsafe release read")
			}
			add := []vcs.Credential{{Value: privateValue, ExpiresBy: deadline}}
			if err := s.UpdateReleases(t.Context(), add, nil); err == nil || strings.Contains(err.Error(), privateValue) {
				t.Fatal("unsafe release update")
			}
			after, err := os.ReadFile(path)
			must(t, err)
			if string(after) != data {
				t.Fatal("overwrote malformed data")
			}
		})
	}
}

func TestReleaseInvalidUpdates(t *testing.T) {
	t.Parallel()
	s := open(t, directory(t))
	ctx := t.Context()
	valid := []vcs.Credential{{Value: privateValue, ExpiresBy: deadline}}
	must(t, s.UpdateReleases(ctx, valid, nil))
	for _, bad := range []vcs.Credential{
		{Value: "\xff", ExpiresBy: deadline},
		{Value: privateValue, ExpiresBy: privateValue},
		{ExpiresBy: deadline},
		{Value: strings.Repeat("x", 1<<20), ExpiresBy: deadline},
	} {
		if err := s.UpdateReleases(ctx, []vcs.Credential{bad}, valid); err == nil || strings.Contains(err.Error(), privateValue) {
			t.Fatal("unsafe addition")
		}
		pending(t, s, valid...)
	}
	if err := s.UpdateReleases(ctx, nil, []vcs.Credential{valid[0], {Value: privateValue}}); err == nil || strings.Contains(err.Error(), privateValue) {
		t.Fatal("unsafe removal")
	}
	pending(t, s, valid...)
}
