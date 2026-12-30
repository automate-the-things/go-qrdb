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

package embedded_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// TestFactorAdd_PasskeyKeyRefused drives the factor service every transport
// handler of a node calls. A caller cannot set what a passkey sign-in is
// verified against; the host that ran the enrollment ceremony records it, for
// each passkey on its own.
func TestFactorAdd_PasskeyKeyRefused(t *testing.T) {
	forEachLoginNode(t, func(t *testing.T, n *node.Node) {
		ctx, userID := createLoginAccount(t, n, "alice")
		factors := n.UserAuthFactorService()

		passkey := func(id string, metadata map[string]string) *auth.AuthFactor {
			return &auth.AuthFactor{
				ID:         id,
				UserID:     userID,
				Type:       auth.AuthFactorFIDO2,
				Credential: []byte("credential-" + id),
				Metadata:   metadata,
			}
		}
		require.NoError(t, factors.Add(ctx, userID, passkey("plain", nil)))

		for key, value := range map[string]string{
			auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIA",
			auth.MetadataPasskeyFlags:     "69",
			auth.MetadataPasskeySignCount: "7",
			"Passkey_Sign_Count":          "7",
		} {
			forged := passkey("forged", map[string]string{key: value})
			for call, err := range map[string]error{
				"Add":    factors.Add(ctx, userID, forged),
				"Rotate": factors.Rotate(ctx, "plain", forged),
			} {
				var reserved *auth.ReservedMetadataKeyError
				require.ErrorAs(t, err, &reserved, "%s with %s", call, key)
				require.Equal(t, key, reserved.Key, call)
				require.Equal(t, auth.PasskeyMetadataPrefix, reserved.Prefix, call)
			}
		}
		stored, err := factors.List(ctx, userID)
		require.NoError(t, err)
		require.Len(t, stored, 1, "a refused call stored a factor")
		require.Equal(t, "plain", stored[0].ID)
		require.Nil(t, stored[0].RevokedAt, "a refused Rotate revoked the factor")

		recorder, ok := factors.(service.AttestationRecorder)
		require.True(t, ok, "%T does not implement service.AttestationRecorder", factors)
		recorded := map[string]map[string]string{
			"first": {
				auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIA",
				auth.MetadataPasskeyFlags:     "69",
				auth.MetadataPasskeySignCount: "7",
			},
			"second": {
				auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIQ",
				auth.MetadataPasskeyFlags:     "5",
				auth.MetadataPasskeySignCount: "0",
			},
		}
		for _, id := range []string{"first", "second"} {
			require.NoError(t, recorder.AddAttested(ctx, userID, passkey(id, recorded[id]),
				auth.VerifiedAttestation{Level: auth.AttestationLevelNone}))
		}

		stored, err = factors.List(ctx, userID)
		require.NoError(t, err)
		require.Len(t, stored, 3)
		for _, factor := range stored {
			for key, value := range recorded[factor.ID] {
				require.Equal(t, value, factor.Metadata[key], "%s of passkey %s", key, factor.ID)
			}
		}
	})
}
