// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
