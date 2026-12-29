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

//go:build qrdb_vlog

package node_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"testing"

	"github.com/stretchr/testify/require"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// An embedder that imports nothing of pkg/ matches the two refusals of the
// verifiable log by their sdk names, reads the log each one is about, and
// checks a signed head against the log's public key.
func TestVlogNames_ErrorsAndHead(t *testing.T) {
	const origin = "logs.example.com/ledger"
	ctx := context.Background()
	logs := bootClientNode(t, true, nil).Client().Vlog()

	create := &vlogwire.CreateRequest{Log: "ledger", Origin: origin, SigningKeyType: sdk.HeadSignatureEd25519}
	created, err := logs.VlogCreate(ctx, create)
	require.NoError(t, err)
	ledger := sdk.VlogLogID{TenantID: created.TenantID, Database: created.Database, Log: "ledger"}

	_, err = logs.VlogCreate(ctx, create)
	var exists *sdk.VlogLogExistsError
	require.ErrorAs(t, err, &exists)
	require.Equal(t, ledger, exists.ID)

	_, err = logs.VlogAppend(ctx, &vlogwire.AppendRequest{Log: "absent", Entries: [][]byte{[]byte("a")}})
	var absent *sdk.VlogLogNotFoundError
	require.ErrorAs(t, err, &absent)
	require.Equal(t, sdk.VlogLogID{TenantID: created.TenantID, Database: created.Database, Log: "absent"}, absent.ID)

	_, err = logs.VlogAppend(ctx, &vlogwire.AppendRequest{Log: "ledger", Entries: [][]byte{[]byte("a"), []byte("b")}})
	require.NoError(t, err)
	signed, err := logs.VlogSignHead(ctx, &vlogwire.LogRequest{Log: "ledger"})
	require.NoError(t, err)
	var head sdk.VlogSignedHead = signed.Head
	require.EqualValues(t, 2, head.Size)
	require.NotNil(t, created.Key)
	require.Equal(t, created.Key.Version, head.KeyVersion)

	logKey, err := x509.ParsePKIXPublicKey(created.Key.PublicKey)
	require.NoError(t, err)
	require.NoError(t, sdk.VlogVerifyHead(logKey, origin, head))
	otherKey, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	require.Error(t, sdk.VlogVerifyHead(otherKey, origin, head))
}
