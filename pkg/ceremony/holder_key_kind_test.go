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

package ceremony

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestRegister_RefusesRSAHolderKeys: a holder's certificate key must be ECDSA
// P-256, P-384 or P-521, or Ed25519. RSA is refused at enrolment with
// *UnsupportedHolderKeyError: no decoy can be derived per name for an RSA key
// at a cost that does not reveal it, so an RSA holder would be told apart
// from a stranger by the key type alone.
func TestRegister_RefusesRSAHolderKeys(t *testing.T) {
	e := newHolderEnv(t, 2, 2)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	_, err = e.svc.RegisterOfficer(context.Background(), seal.DomainUnseal, newHolderWithKey(t, "alice", "", key).request("admin"))
	var unsupported *UnsupportedHolderKeyError
	require.ErrorAs(t, err, &unsupported)
	require.Equal(t, "RSA", unsupported.Algorithm)

	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, err = e.svc.RegisterOfficer(context.Background(), seal.DomainUnseal, newHolderWithKey(t, "bob", "", edKey).withEncryptionKey(t, testEnvelopeKEM(keydelivery.KEMX25519)).request("admin"))
	require.NoError(t, err, "Ed25519 is enrolled")
	_, err = e.svc.RegisterOfficer(context.Background(), seal.DomainUnseal, newP384Holder(t, "carol", "").request("admin"))
	require.NoError(t, err, "P-384 is enrolled")
}
