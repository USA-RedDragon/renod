package local

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"
)

func observeWorkerExit(pid int) error {
	if pid <= 0 {
		return syscall.EINVAL
	}
	fd, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	unix.CloseOnExec(fd)
	change := []unix.Kevent_t{{Ident: uint64(pid), Filter: unix.EVFILT_PROC, Flags: unix.EV_ADD | unix.EV_ONESHOT, Fflags: unix.NOTE_EXIT}}
	events := make([]unix.Kevent_t, 1)
	for {
		n, err := unix.Kevent(fd, change, events, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.ESRCH) {
			return nil
		}
		if err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		event := events[0]
		if event.Flags&unix.EV_ERROR != 0 {
			if event.Data == int64(syscall.ESRCH) {
				return nil
			}
			return syscall.EIO
		}
		if event.Fflags&unix.NOTE_EXIT != 0 {
			return nil
		}
	}
}
