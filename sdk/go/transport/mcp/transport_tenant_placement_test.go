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
