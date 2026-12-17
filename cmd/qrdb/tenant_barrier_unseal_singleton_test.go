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

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantBarrierUnseal_OneNodeIsUnsealedAtItsOwnEndpoint: --server's node
// answers the status with a serving set of one other node, n1 (it does not
// host the tenant itself). The unseal goes to n1 at the endpoint n1
// publishes, never to --server's node, on every network transport: here n1
// is unreachable, so the unseal fails naming n1, and --server's node, which
// would have reported success while n1 stayed sealed, receives nothing.
func TestTenantBarrierUnseal_OneNodeIsUnsealedAtItsOwnEndpoint(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	for _, transportType := range []string{transportREST, transportGRPC, transportQUIC, transportMCP} {
		t.Run(transportType, func(t *testing.T) {
			r := newUnsealRecorder([]tenant.BarrierNode{unreachableOnEvery("n1:7000")}, nil)
			out, err := runCLI(tenantRootOver(r.svc)(), context.Background(), "--transport", transportType, "--timeout", "2s", "--ca-file", fanOutCAFile(t),
				"tenant", "barrier-unseal", "--id", "acme", "--key", key)
			var fanOut *BarrierFanOutError
			if !errors.As(err, &fanOut) || strings.Join(fanOut.Failed, ",") != "n1:7000" {
				t.Fatalf("err = %v, output %q; want *BarrierFanOutError naming n1", err, out)
			}
			if r.statuses != 1 || len(r.unseals) != 0 {
				t.Fatalf("%d statuses, %d unseals at --server's node; want the status read and no unseal", r.statuses, len(r.unseals))
			}
		})
	}
}

// TestTenantBarrierUnseal_OneNodeNeedsANetworkTransport: a unix or
// embedded client reaches only its local node, which need not be the one
// node serving the barrier, so the unseal is refused before any is sent.
func TestTenantBarrierUnseal_OneNodeNeedsANetworkTransport(t *testing.T) {
	r := newUnsealRecorder([]tenant.BarrierNode{unreachableOnEvery("n1:7000")}, nil)
	_, err := runCLI(tenantRootOver(r.svc)(), context.Background(),
		"tenant", "barrier-unseal", "--id", "acme", "--key", base64.StdEncoding.EncodeToString([]byte("credential")))
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || invalid.Arg != "--transport" || !strings.Contains(invalid.Reason, "n1:7000") {
		t.Fatalf("err = %v; want *InvalidArgError on --transport naming n1", err)
	}
	if len(r.unseals) != 0 {
		t.Fatalf("%d unseals; want none", len(r.unseals))
	}
}

// TestTenantBarrierUnseal_LocalOneNodeUnsealsServerNode: the one node serving
// the barrier is the node that answered the status (Local), so --server's
// node is unsealed on its own client over any transport, unix and embedded
// included; its published endpoints (unreachable here) are not dialed.
func TestTenantBarrierUnseal_LocalOneNodeUnsealsServerNode(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	for _, transportType := range []string{transportUnix, transportEmbedded, transportREST, transportGRPC, transportQUIC, transportMCP} {
		t.Run(transportType, func(t *testing.T) {
			local := unreachableOnEvery("n1:7000")
			local.Local = true
			r := newUnsealRecorder([]tenant.BarrierNode{local}, nil)
			out, err := runCLI(tenantRootOver(r.svc)(), context.Background(), "--transport", transportType, "--timeout", "2s",
				"tenant", "barrier-unseal", "--id", "acme", "--key", key)
			if err != nil {
				t.Fatalf("barrier-unseal: %v, output %q", err, out)
			}
			if r.statuses != 1 || len(r.unseals) != 1 || string(r.unseals[0]) != "credential" || !strings.Contains(out, "OK") {
				t.Fatalf("%d statuses, unseals %q, output %q; want --server's node unsealed", r.statuses, r.unseals, out)
			}
		})
	}
}

// TestTenantBarrierUnseal_RemoteOneNodeRefusedOverUnix: over unix the one
// serving node, not the node that answered, is refused before any unseal.
func TestTenantBarrierUnseal_RemoteOneNodeRefusedOverUnix(t *testing.T) {
	r := newUnsealRecorder([]tenant.BarrierNode{unreachableOnEvery("n1:7000")}, nil)
	_, err := runCLI(tenantRootOver(r.svc)(), context.Background(), "--transport", transportUnix,
		"tenant", "barrier-unseal", "--id", "acme", "--key", base64.StdEncoding.EncodeToString([]byte("credential")))
	var invalid *InvalidArgError
	if !errors.As(err, &invalid) || invalid.Arg != "--transport" || !strings.Contains(invalid.Reason, "unix reaches only the local node") {
		t.Fatalf("err = %v; want *InvalidArgError on --transport for unix", err)
	}
	if len(r.unseals) != 0 {
		t.Fatalf("%d unseals; want none", len(r.unseals))
	}
}

// TestTenantBarrierUnseal_StandaloneUnsealsServerNode: a standalone node
// reports no serving set; its barrier is unsealed on --server's node over
// any transport.
func TestTenantBarrierUnseal_StandaloneUnsealsServerNode(t *testing.T) {
	r := newUnsealRecorder(nil, nil)
	out, err := runCLI(tenantRootOver(r.svc)(), context.Background(),
		"tenant", "barrier-unseal", "--id", "acme", "--key", base64.StdEncoding.EncodeToString([]byte("credential")))
	if err != nil {
		t.Fatalf("barrier-unseal: %v", err)
	}
	if r.statuses != 1 || len(r.unseals) != 1 || string(r.unseals[0]) != "credential" || !strings.Contains(out, "OK") {
		t.Fatalf("%d statuses, unseals %q, output %q; want --server's node unsealed", r.statuses, r.unseals, out)
	}
}
