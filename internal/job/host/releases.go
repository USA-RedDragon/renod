package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"time"
	"unicode/utf8"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	releaseFile     = "releases.json"
	maxReleaseBytes = 1 << 20
)

type releaseEntry struct {
	Value     string `json:"value"`
	ExpiresBy string `json:"expires_by"`
}

func releaseExpiry(c vcs.Credential) (time.Time, error) {
	expires, err := time.Parse(time.RFC3339Nano, c.ExpiresBy)
	if err != nil || c.Value == "" || !utf8.ValidString(c.Value) {
		return time.Time{}, errors.New("invalid revocation credential")
	}
	return expires, nil
}

func readReleases(root *os.Root) ([]vcs.Credential, error) {
	info, err := root.Lstat(releaseFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if info.Size() > maxReleaseBytes {
		return nil, errors.New("oversized revocation file")
	}
	data, err := Read(root, releaseFile)
	if err != nil {
		return nil, err
	}
	var entries []releaseEntry
	if json.Unmarshal(data, &entries) != nil || entries == nil {
		return nil, errors.New("invalid revocation file")
	}
	canonical, err := json.Marshal(entries)
	if err != nil || !bytes.Equal(data, canonical) {
		return nil, errors.New("unexpected revocation data")
	}
	pending := make([]vcs.Credential, len(entries))
	for i, entry := range entries {
		pending[i] = vcs.Credential(entry)
		if _, err := releaseExpiry(pending[i]); err != nil {
			return nil, err
		}
	}
	return pending, nil
}

// PendingReleases includes expired credentials until the next update.
func (s *Store) PendingReleases(ctx context.Context) ([]vcs.Credential, error) {
	var pending []vcs.Credential
	err := s.WithLock(ctx, func(root *os.Root) error {
		var err error
		pending, err = readReleases(root)
		return err
	})
	return pending, err
}

// UpdateReleases atomically merges outstanding credentials and drops completed or expired ones.
func (s *Store) UpdateReleases(ctx context.Context, add, remove []vcs.Credential) error {
	return s.WithLock(ctx, func(root *os.Root) error {
		entries, err := readReleases(root)
		if err != nil {
			return err
		}
		seen := make(map[vcs.Credential]bool)
		for _, c := range remove {
			if _, err := releaseExpiry(c); err != nil {
				return err
			}
			seen[c] = true
		}
		next := make([]releaseEntry, 0, len(entries))
		now := time.Now()
		for _, c := range append(entries, add...) {
			expires, err := releaseExpiry(c)
			if err != nil {
				return err
			}
			if !seen[c] && expires.After(now) {
				next = append(next, releaseEntry(c))
				seen[c] = true
			}
		}
		if entries == nil && len(next) == 0 {
			return nil
		}
		data, err := json.Marshal(next)
		if err != nil || len(data) > maxReleaseBytes {
			return errors.New("encode revocations")
		}
		return Write(root, releaseFile, data)
	})
}
