package host

import "golang.org/x/sys/unix"

func localFS(path string) error {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return err
	}
	return checkFS(stat.Type)
}

// Statfs_t.Type is signed on some architectures, and may be only 32 bits.
func checkFS[T int32 | uint32 | int64](magic T) error {
	const zfs = 0x2fc12fc1
	switch int64(magic) & 0xffffffff {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.F2FS_SUPER_MAGIC, unix.BCACHEFS_SUPER_MAGIC, unix.OVERLAYFS_SUPER_MAGIC, unix.TMPFS_MAGIC, zfs:
		return nil
	default:
		return ErrFilesystem
	}
}
