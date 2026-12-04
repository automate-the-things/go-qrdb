// Copyright 2026 Jeremy Hahn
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

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A request object resent through the node's own SDK client after an earlier
// call consumed its SO PIN is refused client-side with *sdk.ConsumedPINError,
// on a standalone node and on a raft node alike (ruling 1350).
func TestNode_ResentConsumedPIN_Refused(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []struct {
		name string
		boot func(t *testing.T) *Node
	}{
		{"standalone", func(t *testing.T) *Node {
			n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil,
				WithTenantIsolation(),
				WithDefaultTenantEntitlements(volumeEntitlements()),
			)
			require.NoError(t, err)
			return n
		}},
		{"raft", func(t *testing.T) *Node {
			n, err := NewClusteredNode(ctx, newRaftIsolationConfig(t), raftMembers(), nil,
				WithTenantIsolation(),
				WithDefaultTenantEntitlements(raftEntitlements()),
				WithNoSyncWrites(),
			)
			require.NoError(t, err)
			return n
		}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			n := mode.boot(t)
			t.Cleanup(func() { _ = n.Close() })
			barrier := n.Client().Barrier()

			req := &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2, SOPin: transport.Secret("so-pin-4821")}
			// The first send reaches the node; whatever it answers, it
			// consumes the request's PIN.
			_, first := barrier.BarrierRekeyStart(ctx, req)
			var cErr *sdk.ConsumedPINError
			require.False(t, errors.As(first, &cErr), "first send refused as consumed: %v", first)

			_, err := barrier.BarrierRekeyStart(ctx, req)
			require.ErrorAs(t, err, &cErr)
			require.Equal(t, "BarrierRekeyStart", cErr.Method)
			require.Equal(t, "SO PIN", cErr.Field)
		})
	}
}
