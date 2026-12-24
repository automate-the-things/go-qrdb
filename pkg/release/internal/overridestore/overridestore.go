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

// Package overridestore holds the release a test binary installs in place of the
// one this binary was built as. Only release (which reads it) and
// release/releasetest (which sets it, in a test binary only) can import it,
// so no package outside release can change the release a node announces.
package overridestore

import "sync/atomic"

// installed is the installed release, or nil. It is atomic so a test may
// change the release while a node's handshakes read it.
var installed atomic.Pointer[string]

// Load returns the installed release and true, or "" and false when no
// release is installed.
func Load() (string, bool) {
	v := installed.Load()
	if v == nil {
		return "", false
	}
	return *v, true
}

// Install installs v and returns the function that puts back whatever was
// installed before, so nested installs unwind in reverse order.
func Install(v string) (restore func()) {
	old := installed.Swap(&v)
	return func() { installed.Store(old) }
}

// Remove uninstalls any installed release and returns the function that puts
// it back, so a test can run as the binary's own build.
func Remove() (restore func()) {
	old := installed.Swap(nil)
	return func() { installed.Store(old) }
}
