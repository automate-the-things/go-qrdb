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
