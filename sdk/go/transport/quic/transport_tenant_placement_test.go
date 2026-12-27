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

package quic

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTenantPlacementPolicy_RefusalKeepsRequestError: a refusal frame
// reaches the caller as the *transport.RequestError mapWireError built, with
// its status, reason, metadata and retry delay, not a second wrapper that
// hides them from errors.As.
func TestTenantPlacementPolicy_RefusalKeepsRequestError(t *testing.T) {
	md := map[string]string{"tenant": "acme", "epoch": "1", "admitted": "0", "needed": "1"}
	body, err := wire.EncodeErrorPayload(wire.StatusInvalidArgument, wire.ErrorPayload{
		Message:       "too few nodes",
		RetryAfter:    3 * time.Second,
		HasRetryAfter: true,
		Info:          &wire.ErrorInfo{Domain: transport.RefusalDomain, Reason: transport.ReasonPlacementPolicyTooFewNodes, Metadata: md},
	})
	if err != nil {
		t.Fatalf("EncodeErrorPayload: %v", err)
	}
	tr := NewFrameTransport("", func(context.Context, string, string, []byte) (uint16, []byte, error) {
		return wire.StatusInvalidArgument, body, nil
	})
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
			var reqErr *transport.RequestError
			if err := call(); !errors.As(err, &reqErr) {
				t.Fatalf("got %v, want *transport.RequestError", err)
			}
			if reqErr.StatusCode != int(wire.StatusInvalidArgument) || reqErr.RetryAfter != 3*time.Second ||
				reqErr.Reason != transport.ReasonPlacementPolicyTooFewNodes || len(reqErr.Metadata) == 0 {
				t.Fatalf("RequestError = status %d retry %v reason %q metadata %v; want the frame's",
					reqErr.StatusCode, reqErr.RetryAfter, reqErr.Reason, reqErr.Metadata)
			}
		})
	}
}
