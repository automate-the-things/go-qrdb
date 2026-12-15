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

package overridestore

import (
	"sync"
	"testing"
)

func wantLoad(t *testing.T, want string, wantOK bool) {
	t.Helper()
	got, ok := Load()
	if got != want || ok != wantOK {
		t.Fatalf("Load() = %q, %v; want %q, %v", got, ok, want, wantOK)
	}
}

// TestLoad_NothingInstalled: with no release installed Load reports none, so
// release falls through to the binary's own build.
func TestLoad_NothingInstalled(t *testing.T) {
	t.Cleanup(Remove())
	wantLoad(t, "", false)
}

// TestInstall_NestedUnwindsInReverse: each restore puts back exactly what the
// matching Install replaced, including "nothing installed".
func TestInstall_NestedUnwindsInReverse(t *testing.T) {
	t.Cleanup(Remove())
	outer := Install("0.58.0-alpha")
	wantLoad(t, "0.58.0-alpha", true)
	inner := Install("0.59.0-alpha")
	wantLoad(t, "0.59.0-alpha", true)
	inner()
	wantLoad(t, "0.58.0-alpha", true)
	outer()
	wantLoad(t, "", false)
}

// TestInstall_EmptyReleaseIsInstalled: an installed empty release is a
// release (a peer announcing none), distinct from nothing installed.
func TestInstall_EmptyReleaseIsInstalled(t *testing.T) {
	t.Cleanup(Remove())
	restore := Install("")
	wantLoad(t, "", true)
	restore()
	wantLoad(t, "", false)
}

// TestRemove_RestoresInstalled: Remove hides an installed release until its
// restore runs.
func TestRemove_RestoresInstalled(t *testing.T) {
	t.Cleanup(Remove())
	restoreInstall := Install("1.5.0")
	restoreRemove := Remove()
	wantLoad(t, "", false)
	restoreRemove()
	wantLoad(t, "1.5.0", true)
	restoreInstall()
	wantLoad(t, "", false)
}

// TestLoad_ConcurrentWithInstall: a node's handshakes read the release while
// a test changes it; the race detector checks the store is safe for that.
func TestLoad_ConcurrentWithInstall(t *testing.T) {
	t.Cleanup(Remove())
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				Install("1.4.2")()
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if v, ok := Load(); ok && v != "1.4.2" {
					t.Errorf("Load() = %q mid-install", v)
					return
				}
			}
		}()
	}
	wg.Wait()
}
