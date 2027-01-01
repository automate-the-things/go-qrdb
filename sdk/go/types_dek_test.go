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

package sdk_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// Compile-time checks that each name is the pkg/dek type itself, not a type
// of its own: a pointer to one is assignable to a pointer to the other only
// for identical types. The provider an embedder writes from these names alone
// is in node/dekprovider.
var (
	_ *dek.Provider      = (*sdk.DEKProvider)(nil)
	_ *dek.NamedProvider = (*sdk.DEKNamedProvider)(nil)
	_ *dek.KeyRewrapper  = (*sdk.DEKKeyRewrapper)(nil)

	_ *dek.Status      = (*sdk.DEKStatus)(nil)
	_ *dek.VersionInfo = (*sdk.DEKVersionInfo)(nil)
	_ *dek.Sealed      = (*sdk.DEKSealed)(nil)
	_ *dek.Opened      = (*sdk.DEKOpened)(nil)
	_ *dek.Rewrapped   = (*sdk.DEKRewrapped)(nil)
	_ *dek.KeyInfo     = (*sdk.DEKKeyInfo)(nil)
)

// TestSDK_DEKErrorsKeepTheirClass holds each error name to the sentinel class
// the transports map to a status code.
func TestSDK_DEKErrorsKeepTheirClass(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		class error
	}{
		"DEKInvalidInputError":         {&sdk.DEKInvalidInputError{}, dek.ErrInvalidInput},
		"DEKMalformedCiphertextError":  {&sdk.DEKMalformedCiphertextError{}, dek.ErrMalformedCiphertext},
		"DEKAuthenticationFailedError": {&sdk.DEKAuthenticationFailedError{}, dek.ErrAuthenticationFailed},
		"DEKUnknownVersionError":       {&sdk.DEKUnknownVersionError{}, dek.ErrUnknownVersion},
		"DEKVersionRetiredError":       {&sdk.DEKVersionRetiredError{}, dek.ErrVersionRetired},
		"DEKRetireCurrentVersionError": {&sdk.DEKRetireCurrentVersionError{}, dek.ErrRetireCurrentVersion},
		"DEKConcurrentUpdateError":     {&sdk.DEKConcurrentUpdateError{}, dek.ErrConcurrentUpdate},
		"DEKUnknownKeyError":           {&sdk.DEKUnknownKeyError{}, dek.ErrUnknownKey},
		"DEKKeyExistsError":            {&sdk.DEKKeyExistsError{}, dek.ErrKeyExists},
		"DEKKeyDisabledError":          {&sdk.DEKKeyDisabledError{}, dek.ErrKeyDisabled},
		"DEKKeyDestroyedError":         {&sdk.DEKKeyDestroyedError{}, dek.ErrKeyDestroyed},
		"DEKUnsupportedError":          {&sdk.DEKUnsupportedError{}, dek.ErrUnsupported},
	} {
		if !errors.Is(tc.err, tc.class) {
			t.Errorf("%s does not match %v", name, tc.class)
		}
	}
}
