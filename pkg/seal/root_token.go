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

package seal

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"io"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	rootTokenSize = 32
	// #nosec G101 -- HKDF/HMAC domain-separation label, not a credential.
	rootTokenHMACInfo = "go-qrdb/root-token/v2"
)

// RootToken represents a generated root token that proves a quorum of share
// holders consented. Token is the hex form of an algorithm header and the MAC
// that header names, keyed with the root key, over the header, a random nonce
// and a purpose label. The MAC is HMAC-SHA-256 unless the barrier selects
// another.
type RootToken struct {
	Token     string    `json:"token"`
	CreatedAt time.Time `json:"created_at"`
}

// deriveRootToken mints a root token from the root key an OpRootToken quorum
// authenticated, with the MAC algorithms names, HMAC-SHA-256 when it names
// none. The key is read under a borrow and never copied out.
func deriveRootToken(algorithms algparams.Selection, rootKey *secure.Buffer) (*RootToken, error) {
	nonce := make([]byte, rootTokenSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	token, err := rootTokenBytes(algparams.Header{MAC: cmp.Or(algorithms.MAC, algparams.HMACSHA256)}, rootKey, nonce)
	if err != nil {
		return nil, ErrRootTokenVerificationFailed
	}
	return &RootToken{Token: hex.EncodeToString(token), CreatedAt: time.Now()}, nil
}

// rootTokenBytes returns the token h's MAC gives for nonce: h's stored form,
// then the MAC over it, nonce and the purpose label.
func rootTokenBytes(h algparams.Header, rootKey *secure.Buffer, nonce []byte) ([]byte, error) {
	token, err := h.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if err := rootKey.WithBytes(func(key []byte) error {
		mac, err := h.NewMAC(key)
		if err != nil {
			return err
		}
		mac.Write(token)
		mac.Write(nonce)
		mac.Write([]byte(rootTokenHMACInfo))
		token = mac.Sum(token)
		return nil
	}); err != nil {
		return nil, err
	}
	return token, nil
}
