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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	rootTokenSize = 32
	// #nosec G101 -- HKDF/HMAC domain-separation label, not a credential.
	rootTokenHMACInfo = "go-qrdb/root-token/v1"
)

// RootToken represents a generated root token that proves a quorum of share
// holders consented. The token is derived from the root key using
// HMAC-SHA256 over a random nonce.
type RootToken struct {
	Token     string    `json:"token"`
	CreatedAt time.Time `json:"created_at"`
}

// deriveRootToken mints a root token from the root key an OpRootToken quorum
// authenticated. The key is read under a borrow and never copied out.
func deriveRootToken(rootKey *secure.Buffer) (*RootToken, error) {
	nonce := make([]byte, rootTokenSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	var tokenBytes []byte
	if err := rootKey.WithBytes(func(key []byte) error {
		mac := hmac.New(sha256.New, key)
		mac.Write(nonce)
		mac.Write([]byte(rootTokenHMACInfo))
		tokenBytes = mac.Sum(nil)
		return nil
	}); err != nil {
		return nil, ErrRootTokenVerificationFailed
	}
	return &RootToken{Token: hex.EncodeToString(tokenBytes), CreatedAt: time.Now()}, nil
}
