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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// A state machine keeps revision history exactly when its descriptor
// declares the MVCC capability; an unregistered type keeps none.
//
// The two synthetic types go into a test-local registry, never the
// process-global one: smCells requires the global registry to hold exactly
// the production types its battery covers, and a type registered here would
// outlive this test and fail it on every -count iteration after the first.
// The test is in package lifecycle so it reaches the unexported seam
// directly: an export_test.go read from lifecycle_test is undefined to gosec's
// loader and reddens the Security job (see GOSEC_FLAGS in the Makefile).
func TestStateMachineKeepsRevisionHistory(t *testing.T) {
	r := statemachine.NewRegistry()
	r.RegisterWithDescriptor("lifecycle-test-mvcc", func() sm.CreateFunc { return nil },
		statemachine.Descriptor{Capabilities: []statemachine.Capability{statemachine.CapabilityKV, statemachine.CapabilityMVCC}})
	r.RegisterWithDescriptor("lifecycle-test-kv", func() sm.CreateFunc { return nil },
		statemachine.Descriptor{Capabilities: []statemachine.Capability{statemachine.CapabilityKV}})

	if !keepsRevisionHistory(r.Describe, "lifecycle-test-mvcc") {
		t.Fatal("an MVCC-capable state machine reported no revision history")
	}
	if keepsRevisionHistory(r.Describe, "lifecycle-test-kv") {
		t.Fatal("a KV-only state machine reported revision history")
	}
	if StateMachineKeepsRevisionHistory("lifecycle-test-mvcc") {
		t.Fatal("a type registered only in a test-local registry leaked into the global one")
	}
	if StateMachineKeepsRevisionHistory("memory") {
		t.Fatal("the built-in memory state machine keeps no revision history")
	}
	if StateMachineKeepsRevisionHistory("no-such-type") {
		t.Fatal("an unregistered type reported revision history")
	}
}
