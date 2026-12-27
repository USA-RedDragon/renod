//go:build linux || darwin

// Package host coordinates durable state for runners on one machine.
package host

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

var ErrUnsafe = errors.New("unsafe host state path")

func private(info os.FileInfo, mode os.FileMode) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && info.Mode() == mode && int(stat.Uid) == os.Geteuid() && (info.IsDir() || stat.Nlink == 1)
}

func checkDir(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !private(info, os.ModeDir|0700) {
		return fmt.Errorf("%w: %s", ErrUnsafe, name)
	}
	return nil
}

func checkParent(root *os.Root, name string) error {
	if name == "." || !fs.ValidPath(name) {
		return ErrUnsafe
	}
	for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
		if err := checkDir(root, dir); err != nil {
			return err
		}
	}
	return nil
}

func syncParent(root *os.Root, name string) error {
	dir, err := root.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func Mkdir(root *os.Root, name string) error {
	if err := checkParent(root, name); err != nil {
		return err
	}
	if err := root.Mkdir(name, 0700); err != nil {
		return err
	}
	return syncParent(root, name)
}

func Remove(root *os.Root, name string) error {
	if err := checkParent(root, name); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !private(info, 0600) && !private(info, os.ModeDir|0700) {
		return ErrUnsafe
	}
	if err := root.RemoveAll(name); err != nil {
		return err
	}
	return syncParent(root, name)
}

func Read(root *os.Root, name string) ([]byte, error) {
	if err := checkParent(root, name); err != nil {
		return nil, err
	}
	return read(root, name)
}

func read(root *os.Root, name string) ([]byte, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !private(info, 0600) {
		return nil, fmt.Errorf("%w: %s", ErrUnsafe, name)
	}
	return root.ReadFile(name)
}

// Write publishes a complete file. A sync error after rename does not imply rollback.
func Write(root *os.Root, name string, data []byte) error {
	if err := checkParent(root, name); err != nil {
		return err
	}
	old, err := read(root, name)
	if err == nil && bytes.Equal(old, data) {
		return nil
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	tmp := filepath.Join(filepath.Dir(name), ".stage-"+rand.Text())
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = root.Rename(tmp, name)
	}
	if err != nil {
		return errors.Join(err, root.Remove(tmp))
	}
	return syncParent(root, name)
}
