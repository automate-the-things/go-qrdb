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

package auth

import (
	"errors"
	"testing"
)

// TestValidateMetadata_PasskeyPrefixRefused: a caller cannot set the key, the
// flags or the counter a passkey sign-in is verified against, nor a key of the
// namespace that does not exist yet.
func TestValidateMetadata_PasskeyPrefixRefused(t *testing.T) {
	for _, key := range []string{
		MetadataPasskeyPublicKey,
		MetadataPasskeyFlags,
		MetadataPasskeySignCount,
		"Passkey_Public_Key",
		"PASSKEY_SIGN_COUNT",
		"passkey_not_defined_yet",
		"passkey_",
	} {
		t.Run(key, func(t *testing.T) {
			err := ValidateMetadata(map[string]string{"vendor": "acme", key: "1"})
			var reserved *ReservedMetadataKeyError
			if !errors.As(err, &reserved) {
				t.Fatalf("error = %v (%T), want *ReservedMetadataKeyError", err, err)
			}
			if !errors.Is(err, ErrReservedMetadata) {
				t.Error("errors.Is(err, ErrReservedMetadata) is false")
			}
			if reserved.Key != key || reserved.Prefix != PasskeyMetadataPrefix {
				t.Errorf("error names key %q and prefix %q, want %q and %q",
					reserved.Key, reserved.Prefix, key, PasskeyMetadataPrefix)
			}
		})
	}

	for _, key := range []string{"passkey", "passkeys_seen", "my_passkey_flags"} {
		if err := ValidateMetadata(map[string]string{key: "1"}); err != nil {
			t.Errorf("key %q is outside the namespace and must be allowed; got %v", key, err)
		}
	}
}
