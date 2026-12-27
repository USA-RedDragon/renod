//go:build linux || darwin

package local

import (
	"errors"
	"os"
)

type workerLog struct {
	root *os.Root
	name string
	file *os.File
	size int
	err  error
}

func openWorkerLog(root *os.Root, name string) (*workerLog, error) {
	l := &workerLog{root: root, name: name}
	if err := l.open(); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *workerLog) open() error {
	file, err := l.root.OpenFile(l.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	l.file = file
	l.size = 0
	return nil
}

func (l *workerLog) rotate() error {
	if err := l.file.Close(); err != nil {
		return err
	}
	l.file = nil
	if err := l.root.Rename(l.name, l.name+".1"); err != nil {
		return err
	}
	return l.open()
}

// Keep draining even after disk errors, reporting them after the worker exits.
func (l *workerLog) Write(p []byte) (int, error) {
	const limit = 1 << 20
	total := len(p)
	for len(p) > 0 && l.err == nil {
		if l.size == limit {
			l.err = l.rotate()
			continue
		}
		n, err := l.file.Write(p[:min(len(p), limit-l.size)])
		l.size += n
		p = p[n:]
		l.err = err
	}
	return total, nil
}

func (l *workerLog) Close() error {
	if l.file == nil {
		return l.err
	}
	return errors.Join(l.err, l.file.Close())
}
