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

package config

import (
	"crypto/ecdh"
	"encoding/hex"
)

// validateP256PublicKeyHex checks that value, when set, is the hex encoding of a
// valid uncompressed P-256 point -- the form a first node publishes its
// FIPS-approved bootstrap responder key in. An empty value is valid: the key is
// optional and its presence is what selects the suite. The check is on the
// curve, not just the length, so a mistyped key is refused at config load
// instead of surfacing as a handshake failure against a live peer.
func validateP256PublicKeyHex(field, value string) error {
	if value == "" {
		return nil
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return &ValidationError{Field: field, Reason: "must be hex-encoded"}
	}
	if _, err := ecdh.P256().NewPublicKey(raw); err != nil {
		return &ValidationError{Field: field, Reason: "must be an uncompressed P-256 public key (65 bytes, 130 hex characters) that lies on the curve"}
	}
	return nil
}
