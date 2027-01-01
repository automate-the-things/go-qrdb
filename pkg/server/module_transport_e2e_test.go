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

// module_transport_e2e_test.go is slice 1 of SPEC row module-transport-e2e:
// one module, registered once on one running node, is called by one identity
// on unix, gRPC, QUIC, REST and MCP. A method whose permission the identity
// holds answers with the same result on each; a method whose permission it
// lacks is refused with the same denial on each. The node, the caller and
// each transport's call are those of module_single_descriptor_test.go.

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

// callOnEveryTransport calls fullMethod as the reader, once on each
// transport, and asserts that every call gives the same widget and outcome.
// It returns how many transports it called.
func callOnEveryTransport(t *testing.T, n *descriptorNode, fullMethod string, want moduletest.Widget, wantOutcome callOutcome) int64 {
	t.Helper()
	calls := n.unaryCalls()
	for _, transport := range []string{"unix", "gRPC", "QUIC", "REST", "MCP"} {
		call, ok := calls[transport]
		if !ok {
			t.Fatalf("the node has no %s call", transport)
		}
		t.Run(transport, func(t *testing.T) {
			got, outcome := call(t, n.reader, fullMethod)
			if outcome != wantOutcome || got != want {
				t.Errorf("%s = %+v, %s; want %+v, %s", fullMethod, got, outcome, want, wantOutcome)
			}
		})
	}
	return int64(len(calls))
}

// TestModuleTransportE2E_SameResult: the reader holds Get's permission, so
// each transport answers with the same widget, which names the reader, and
// runs the module's implementation once.
func TestModuleTransportE2E_SameResult(t *testing.T) {
	n := startDescriptorNode(t)

	transports := callOnEveryTransport(t, n, moduletest.GetMethod,
		moduletest.Widget{Name: "w1", Subject: descriptorReader, TenantID: descriptorTenant}, callServed)

	if ran := n.module.Calls(moduletest.GetMethod); ran != transports {
		t.Errorf("Get ran %d times, want %d, once per transport", ran, transports)
	}
}

// TestModuleTransportE2E_SameDenial: the same reader lacks Put's permission,
// so each transport refuses it with the same denial and the module's
// implementation never runs.
func TestModuleTransportE2E_SameDenial(t *testing.T) {
	n := startDescriptorNode(t)

	callOnEveryTransport(t, n, moduletest.PutMethod, moduletest.Widget{}, callDenied)

	if ran := n.module.Calls(moduletest.PutMethod); ran != 0 {
		t.Errorf("a refused Put ran the implementation %d times, want 0", ran)
	}
}
