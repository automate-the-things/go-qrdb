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

package releasetest

import (
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

func TestSet_SetsAndRestores(t *testing.T) {
	before := release.Version()
	restore := Set("1.4.2")
	if got := release.Version(); got != "1.4.2" {
		t.Fatalf("Version() = %q after Set, want 1.4.2", got)
	}
	inner := Set("1.5.0")
	if got := release.Version(); got != "1.5.0" {
		t.Fatalf("Version() = %q after a nested Set, want 1.5.0", got)
	}
	inner()
	if got := release.Version(); got != "1.4.2" {
		t.Fatalf("Version() = %q after the nested restore, want 1.4.2", got)
	}
	restore()
	if got := release.Version(); got != before {
		t.Fatalf("Version() = %q after restore, want %q", got, before)
	}
}

// Set and its restore run while other goroutines read release.Version: under
// -race this fails if the storage is not synchronised.
func TestSet_ConcurrentWithVersion(t *testing.T) {
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					_ = release.Version()
				}
			}
		})
	}
	for range 100 {
		restore := Set("0.59.0-alpha")
		if got := release.Version(); got != "0.59.0-alpha" {
			t.Errorf("Version() = %q after Set, want 0.59.0-alpha", got)
		}
		restore()
	}
	close(stop)
	wg.Wait()
}

// A production binary can never change the release it announces: Set
// panics there and leaves release.Version as it was.
func TestSet_RefusesOutsideATestBinary(t *testing.T) {
	isTestBinary = func() bool { return false }
	t.Cleanup(func() { isTestBinary = testing.Testing })
	before := release.Version()
	defer func() {
		if recover() == nil {
			t.Fatal("Set outside a test binary did not panic")
		}
		if got := release.Version(); got != before {
			t.Fatalf("Version() = %q after the refused Set, want %q", got, before)
		}
	}()
	Set("0.59.0-alpha")
}
