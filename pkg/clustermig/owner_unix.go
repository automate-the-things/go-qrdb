// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

//go:build unix

package clustermig

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// openCredentialDir opens dir itself -- refusing a symlink or anything not a
// directory -- close-on-exec, so the caller can vet the directory it holds and
// open the file relative to it: a directory swapped in after the vetting is
// never the one read.
//
// A package-level var, not a func: it is the seam LocalCredentials.openDir
// opens the directory through, and a test overrides it to inject an
// open failure that chmod cannot reproduce under every uid -- root bypasses
// the DAC check a chmod 0 directory relies on, so "this process cannot open
// its own credentials directory" is otherwise unreproducible when tests run
// as root.
var openCredentialDir = func(dir string) (*os.File, error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: dir, Err: err}
	}
	return os.NewFile(uintptr(fd), dir), nil
}

// openCredentialAt opens name inside the already-opened directory dir for
// reading, without following a symlink and without blocking on a FIFO,
// close-on-exec. The caller checks what it opened on the descriptor.
func openCredentialAt(dir *os.File, name string) (*os.File, error) {
	path := filepath.Join(dir.Name(), name)
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: path, Err: err}
	}
	return os.NewFile(uintptr(fd), path), nil
}

// fileOwner returns the uid that owns fi.
func fileOwner(fi fs.FileInfo) (int, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return int(st.Uid), true
}
