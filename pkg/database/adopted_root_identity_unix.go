//go:build unix

package database

import (
	"fmt"
	"os"
	"syscall"
)

// dirIdentity returns the device and inode of the directory at path, a
// symlink never followed: what tells the directory a create made from one
// put at the same path since (invariant D4, docs/plans/923.md). ok is false
// when the platform reports neither.
func dirIdentity(path string) (dev, ino uint64, ok bool, err error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return 0, 0, false, fmt.Errorf("identify store root %q: %w", path, err)
	}
	dev, ino, ok = fileIdentity(fi)
	return dev, ino, ok, nil
}

// fileIdentity returns the device and inode fi reports: ok is false when
// the platform reports neither.
func fileIdentity(fi os.FileInfo) (dev, ino uint64, ok bool) {
	st, isStat := fi.Sys().(*syscall.Stat_t)
	if !isStat {
		return 0, 0, false
	}
	return statField(st.Dev), statField(st.Ino), true
}

// statField widens a Stat_t field, whose integer type differs between
// unix platforms, to uint64.
func statField[T ~int32 | ~uint32 | ~int64 | ~uint64](v T) uint64 {
	return uint64(v)
}
