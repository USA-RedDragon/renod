package host

import "golang.org/x/sys/unix"

func localFS(path string) error {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return err
	}
	if stat.Flags&unix.MNT_LOCAL == 0 {
		return ErrFilesystem
	}
	return nil
}
