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

package filesys

// SetDefaultForTest replaces Default with fs and returns a function restoring
// the previous one.
//
// It exists for the power-loss harness (pkg/util/fsync/powerloss), which
// layers a recording FS over the operating system's so a test can see each
// sync a caller of Default makes. Only code that reads Default when it does
// its I/O sees the replacement; a value copied out of Default before the call
// keeps the FS it copied.
//
// It is not safe for concurrent use with code reading Default, and it lives in
// a non-test file because the packages that use it are not this one.
func SetDefaultForTest(fs FS) (restore func()) {
	prev := Default
	Default = fs
	return func() { Default = prev }
}
