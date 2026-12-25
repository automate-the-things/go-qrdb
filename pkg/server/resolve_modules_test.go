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

package server_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

// renamedModule is the test module under another name: WithModule refuses two
// modules with one name.
type renamedModule struct{ *moduletest.Module }

func (renamedModule) Name() string { return "renamed" }

// TestResolveModules: the modules come back in the order their options were
// given, and nothing is registered by asking.
func TestResolveModules(t *testing.T) {
	first, second := moduletest.New(), renamedModule{moduletest.New()}
	got := server.ResolveModules(server.WithModule(first), server.WithModule(second))
	if len(got) != 2 || got[0] != first || got[1] != second {
		t.Fatalf("ResolveModules = %v, want the two modules in order", got)
	}
	if n := first.Registrations(); n != 0 {
		t.Errorf("ResolveModules registered the module %d times", n)
	}
	if got := server.ResolveModules(); len(got) != 0 {
		t.Errorf("ResolveModules() = %v, want none", got)
	}
}
