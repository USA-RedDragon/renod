//go:build linux || darwin

package host

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

var ErrBusy = errors.New("host lock already held")

func flock(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrBusy
	}
	return err
}

func acquire(ctx context.Context, f *os.File) error {
	for pause := time.Millisecond; ctx.Err() == nil; pause = min(50*time.Millisecond, pause*2) {
		if err := flock(f); !errors.Is(err, ErrBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
	return ctx.Err()
}

func lockFile(root *os.Root, name string, flags int) (*os.File, error) {
	// os.Root resolves in-tree symlinks itself, even with O_NOFOLLOW.
	before, err := root.Lstat(name)
	if err == nil && !private(before, 0600) {
		return nil, ErrUnsafe
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	f, err := root.OpenFile(name, os.O_RDWR|unix.O_NONBLOCK|unix.O_NOFOLLOW|flags, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !private(info, 0600) || before != nil && !os.SameFile(before, info) {
		f.Close()
		return nil, errors.Join(ErrUnsafe, err)
	}
	return f, nil
}

// TryLock returns a fresh open file description. Release by closing all copies,
// not by unlocking one copy of a descriptor shared with a supervisor.
func TryLock(root *os.Root, name string) (*os.File, error) {
	if err := checkParent(root, name); err != nil {
		return nil, err
	}
	f, err := lockFile(root, name, os.O_CREATE)
	if err != nil {
		return nil, err
	}
	if err := flock(f); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}
