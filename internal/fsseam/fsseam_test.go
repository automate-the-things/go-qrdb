// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fsseam

import (
	"os"
	"testing"
)

type countingObserver struct{ dirs int }

func (o *countingObserver) DirSynced(string)    { o.dirs++ }
func (o *countingObserver) FileSynced(*os.File) {}

// TestSlot_SetRestoresInOrder installs two observers and an empty one and
// unwinds them: each restore puts back exactly what the slot held before,
// and a nil interface empties the slot rather than storing a nil observer.
func TestSlot_SetRestoresInOrder(t *testing.T) {
	var s Slot[SyncObserver]
	if _, ok := s.Get(); ok {
		t.Fatal("zero Slot is not empty")
	}
	first, second := &countingObserver{}, &countingObserver{}
	restoreFirst := s.Set(first)
	restoreNil := s.Set(nil)
	if _, ok := s.Get(); ok {
		t.Fatal("Set(nil) left the slot full")
	}
	restoreSecond := s.Set(second)
	if got, ok := s.Get(); !ok || got != second {
		t.Fatalf("Get = %v, %v; want the second observer", got, ok)
	}
	restoreSecond()
	if _, ok := s.Get(); ok {
		t.Fatal("restoring the second observer did not empty the slot")
	}
	restoreNil()
	if got, ok := s.Get(); !ok || got != first {
		t.Fatalf("Get = %v, %v; want the first observer back", got, ok)
	}
	restoreFirst()
	if _, ok := s.Get(); ok {
		t.Fatal("restoring the first observer did not empty the slot")
	}
}

// TestObserver_EmptyInProduction checks the package-level slot starts empty:
// production code never installs an observer.
func TestObserver_EmptyInProduction(t *testing.T) {
	if _, ok := Observer.Get(); ok {
		t.Fatal("fsseam.Observer is installed without a test installing it")
	}
}
