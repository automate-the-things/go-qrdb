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

//go:build linux || darwin

package volume

import "golang.org/x/sys/unix"

// statfsUsage reports size and free space for the filesystem that dir sits
// on, via the kernel's own statfs(2). Used by the "dir" provider's Usage.
// The returned error, if any, is the raw syscall error; the caller wraps it
// with the pool name rather than this function naming the path.
func statfsUsage(dir string) (Usage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return Usage{}, err
	}
	// #nosec G115 -- block counts and size are kernel-reported filesystem
	// geometry, never attacker-controlled input; overflow of int64 would
	// require an implausible exabyte-scale filesystem.
	blockSize := int64(st.Bsize)
	return Usage{
		SizeBytes: int64(st.Blocks) * blockSize,
		FreeBytes: int64(st.Bavail) * blockSize,
	}, nil
}
