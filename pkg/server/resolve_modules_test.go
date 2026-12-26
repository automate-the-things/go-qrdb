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
