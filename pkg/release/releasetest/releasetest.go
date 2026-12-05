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

// Package releasetest lets a test run a node as another release: Set makes
// release.Version return a chosen release until its restore runs. It is for
// tests only and refuses outside a test binary, so the release package a
// production binary links exports no way to change the release it
// announces.
package releasetest

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/release/internal/overridestore"
)

// isTestBinary is testing.Testing, replaced by the test of Set's refusal
// outside a test binary.
var isTestBinary = testing.Testing

// Set makes release.Version return v until the returned restore function
// runs, which reinstates the release in effect before. It is safe to call
// while other goroutines read release.Version. It panics outside a test
// binary.
//
//	t.Cleanup(releasetest.Set("0.59.0-alpha"))
func Set(v string) (restore func()) {
	if !isTestBinary() {
		panic("releasetest: Set called outside a test binary")
	}
	old := overridestore.Release.Swap(&v)
	return func() { overridestore.Release.Store(old) }
}
