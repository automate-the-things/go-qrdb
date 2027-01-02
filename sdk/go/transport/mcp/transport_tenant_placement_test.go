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

package mcp

import (
	"context"
	"errors"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusingPlacementPolicies is a placementpolicy.Servicer that refuses every
// policy and read with err.
type refusingPlacementPolicies struct{ err error }

func (r refusingPlacementPolicies) Set(context.Context, placementpolicy.Policy) (placementpolicy.Policy, error) {
	return placementpolicy.Policy{}, r.err
}

func (r refusingPlacementPolicies) Get(context.Context, string) (placementpolicy.Policy, bool, error) {
	return placementpolicy.Policy{}, false, r.err
}

// TestTenantPlacementPolicy_RefusalKeepsRequestError: a refusal the server
// sends reaches the caller as the *transport.RequestError callTool built,
// with its status, reason and metadata, not a second wrapper that hides them
// from errors.As.
func TestTenantPlacementPolicy_RefusalKeepsRequestError(t *testing.T) {
	refusal := &placementpolicy.TooFewNodesError{Tenant: "acme", Epoch: 1, Admitted: 0, Needed: 1}
	tr, cleanup := connectTenantInProcess(t, newMockTenantSvc(), mcpapi.WithPlacementPolicies(refusingPlacementPolicies{err: refusal}))
	defer cleanup()

	raw, err := placementpolicy.Policy{Tenant: "acme", Epoch: 1, Nodes: []string{"node-a"}}.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"set": func() error {
			_, err := tr.SetTenantPlacementPolicy(ctx, &transport.SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: raw})
			return err
		},
		"get": func() error {
			_, err := tr.GetTenantPlacementPolicy(ctx, "acme")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call()
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) {
				t.Fatalf("got %v, want *transport.RequestError", err)
			}
			if reqErr.Reason != transport.ReasonPlacementPolicyTooFewNodes || len(reqErr.Metadata) == 0 {
				t.Fatalf("RequestError reason %q metadata %v; want %q with its metadata", reqErr.Reason, reqErr.Metadata, transport.ReasonPlacementPolicyTooFewNodes)
			}
			var few *transport.PlacementPolicyTooFewNodesError
			if !errors.As(err, &few) {
				t.Fatalf("got %v, want *transport.PlacementPolicyTooFewNodesError", err)
			}
		})
	}
}
