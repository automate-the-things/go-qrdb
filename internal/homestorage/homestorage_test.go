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

package homestorage

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestSet_NoSetterRefuses shows Set reports false, and records nothing, when
// no setter is registered: the homes then open with the default storage.
func TestSet_NoSetterRefuses(t *testing.T) {
	prev := setter.Swap(nil)
	t.Cleanup(func() { setter.Store(prev) })

	if Set(struct{}{}, qrdbconfig.StorageConfig{}) {
		t.Fatal("Set with no setter registered = true, want false")
	}
}

// TestSet_RegisteredSetter shows Set hands the node and storage section to
// the registered setter and reports its answer, true and false alike.
func TestSet_RegisteredSetter(t *testing.T) {
	prev := setter.Load()
	t.Cleanup(func() { setter.Store(prev) })

	type node struct{ name string }
	want := &node{name: "n1"}
	var gotNode any
	var calls int
	Register(func(n any, _ qrdbconfig.StorageConfig) bool {
		calls++
		gotNode = n
		_, ok := n.(*node)
		return ok
	})

	if !Set(want, qrdbconfig.StorageConfig{}) {
		t.Fatal("Set on an accepted node = false, want true")
	}
	if gotNode != want {
		t.Fatalf("setter got node %v, want %v", gotNode, want)
	}
	if Set("not a node", qrdbconfig.StorageConfig{}) {
		t.Fatal("Set on a node the setter refuses = true, want false")
	}
	if calls != 2 {
		t.Fatalf("setter called %d times, want 2", calls)
	}
}
