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

// Release is the installed release, or nil. It is atomic so a test may
// change the release while a node's handshakes read it.
var Release atomic.Pointer[string]
