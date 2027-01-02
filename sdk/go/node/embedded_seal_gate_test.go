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

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestNode_EmbeddedClientRefusesWhileSealed pins the node's in-process client
// to the gate its network listeners enforce: once the node barrier is sealed
// through it, the next data request and barrier status are refused with the
// sealed refusal, and the unseal call -- the one call a sealed node serves --
// is answered.
func TestNode_EmbeddedClientRefusesWhileSealed(t *testing.T) {
	cfg := sealedStandaloneConfig(t, t.TempDir())
	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithSealPassphrase([]byte("test-secret")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	ctx := context.Background()
	client := n.Client()
	require.NoError(t, client.KV().Put(ctx, "k", []byte("v")))
	require.NoError(t, client.Barrier().BarrierSeal(ctx))

	err = client.KV().Put(ctx, "k", []byte("v"))
	require.Error(t, err, "the in-process client wrote through a sealed node barrier")
	require.True(t, errors.Is(err, seal.ErrSealed), "err = %v, want the sealed refusal", err)

	_, err = client.Barrier().BarrierStatus(ctx)
	require.True(t, transport.IsBarrierSealed(err), "a sealed node answers no status: err = %v, want the sealed refusal", err)

	require.NoError(t, client.Barrier().BarrierUnseal(ctx, &transport.BarrierUnsealRequest{Secret: []byte("test-secret")}),
		"the unseal call is the one call a sealed node serves")
	st, err := client.Barrier().BarrierStatus(ctx)
	require.NoError(t, err)
	require.False(t, st.Sealed)
}
