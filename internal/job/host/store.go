//go:build linux || darwin

package host

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	identityFile = "identity.json"
	stateLock    = "state.lock"
	leaderLock   = "leader.lock"
	repos        = "repos"
	attempts     = "attempts"
)

var (
	ErrIdentity   = errors.New("incompatible host state identity")
	ErrFilesystem = errors.New("host state requires a supported local filesystem")
)

type identity struct {
	Instance  string `json:"instance,omitempty"`
	Principal string `json:"principal,omitempty"`
	Schema    int    `json:"schema"`
	Backend   string `json:"backend"`
	ID        string `json:"id"`
}

type Store struct {
	dir           string
	id            identity
	state, leader os.FileInfo
}

// ID identifies one installation across processes and restarts.
func (s *Store) ID() string { return s.id.ID }

func prepare(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return ErrUnsafe
	}
	var missing []string
	for p := path; p != "/"; p = filepath.Dir(p) {
		info, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			missing = append(missing, p)
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %s", ErrUnsafe, p)
		}
	}
	for _, dir := range slices.Backward(missing) {
		if err := createDir(dir); err != nil {
			return err
		}
	}
	return localFS(path)
}

func createDir(dir string) error {
	parent := filepath.Dir(dir)
	if err := localFS(parent); err != nil {
		return err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	name := filepath.Base(dir)
	if err := root.Mkdir(name, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	if err := checkDir(root, name); err != nil {
		return err
	}
	return syncParent(root, name)
}

func Open(ctx context.Context, dir, backend string) (*Store, error) {
	return openStore(ctx, dir, backend, vcs.Binding{}, false)
}

// OpenBound pins the first authenticated server's identity under the initialization lock.
func OpenBound(ctx context.Context, dir, backend string, b vcs.Binding, manual bool) (*Store, error) {
	if b.Instance == "" || !manual && b.Principal == "" {
		return nil, ErrForeign
	}
	return openStore(ctx, dir, backend, b, manual)
}

func openStore(ctx context.Context, dir, backend string, b vcs.Binding, manual bool) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if backend == "" {
		return nil, ErrIdentity
	}
	if err := prepare(dir); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if err := checkDir(root, "."); err != nil {
		return nil, err
	}
	// Serialize first use before the permanent lock files exist.
	d, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer d.Close()
	if err := acquire(ctx, d); err != nil {
		return nil, err
	}
	entries, err := d.ReadDir(1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(entries) == 0 {
		if manual {
			return nil, ErrForeign
		}
		if err := initialize(root, backend, b); err != nil {
			return nil, err
		}
	}
	s := &Store{dir: dir}
	if err := s.load(root, backend); err != nil {
		return nil, err
	}
	if b.Instance != "" && (s.id.Instance != b.Instance || s.id.Principal == "" || b.Principal != "" && s.id.Principal != b.Principal) {
		return nil, ErrForeign
	}
	return s, nil
}

func initialize(root *os.Root, backend string, b vcs.Binding) error {
	for _, name := range []string{stateLock, leaderLock} {
		f, err := lockFile(root, name, os.O_CREATE|os.O_EXCL)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	for _, name := range []string{repos, attempts} {
		if err := Mkdir(root, name); err != nil {
			return err
		}
	}
	data, err := json.Marshal(identity{Schema: 1, Instance: b.Instance, Principal: b.Principal, Backend: backend, ID: rand.Text()})
	if err != nil {
		return err
	}
	return Write(root, identityFile, data)
}

func loadIdentity(root *os.Root) (identity, error) {
	data, err := read(root, identityFile)
	if err != nil {
		return identity{}, err
	}
	var id identity
	if err := json.Unmarshal(data, &id); err != nil {
		return identity{}, errors.Join(ErrIdentity, err)
	}
	decoded, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(id.ID)
	if id.Schema != 1 || err != nil || len(decoded) < 16 {
		return identity{}, ErrIdentity
	}
	return id, nil
}

func (s *Store) load(root *os.Root, backend string) error {
	id, err := loadIdentity(root)
	if err != nil {
		return err
	}
	if id.Backend != backend {
		return ErrIdentity
	}
	s.id = id
	if s.state, err = root.Lstat(stateLock); err != nil {
		return err
	}
	if s.leader, err = root.Lstat(leaderLock); err != nil {
		return err
	}
	if !private(s.state, 0600) || !private(s.leader, 0600) {
		return ErrUnsafe
	}
	return checkLayout(root)
}

func checkLayout(root *os.Root) error {
	for _, name := range []string{".", repos, attempts} {
		if err := checkDir(root, name); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) validate(root *os.Root) error {
	info, err := os.Lstat(s.dir)
	if err != nil {
		return err
	}
	if !private(info, os.ModeDir|0700) {
		return ErrUnsafe
	}
	id, err := loadIdentity(root)
	if err != nil {
		return err
	}
	if id != s.id {
		return ErrIdentity
	}
	for name, want := range map[string]os.FileInfo{stateLock: s.state, leaderLock: s.leader} {
		info, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if !os.SameFile(want, info) || !private(info, 0600) {
			return ErrUnsafe
		}
	}
	return checkLayout(root)
}

func (s *Store) WithLock(ctx context.Context, fn func(*os.Root) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	f, err := lockFile(root, stateLock, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := acquire(ctx, f); err != nil {
		return err
	}
	if err := s.validate(root); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(root)
}

func (s *Store) Check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.WithLock(ctx, func(root *os.Root) error {
		name := ".probe-" + rand.Text()
		f, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := root.Remove(name); err != nil {
			return err
		}
		if _, err := f.WriteString("ok\n"); err != nil {
			return err
		}
		return f.Sync()
	})
}
