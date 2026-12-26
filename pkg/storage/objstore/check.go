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

package objstore

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// CheckProvider reports whether New and OpenStore would refuse this provider
// configuration before reading a credential file or calling the backend. It
// reads no file, creates no go-enclave handle and runs no creator.
//
// The refusals, in the order New, OpenStore and CheckProvider all run them:
//
//  1. an empty provider: storage.ErrInvalidPath;
//  2. an archive tier: *ArchiveTierUnsupportedError;
//  3. a credential in settings: *CredentialSettingError;
//  4. a provider neither registered nor compiled in: *UnsupportedProviderError;
//  5. a credential reference the provider does not read: *CredentialIgnoredError;
//  6. a key file without a secret file: ErrCredentialKeyWithoutSecret.
//
// A nil result does not say the credential files exist or that the backend
// accepts the settings: those stay open-time refusals (*CredentialFileError,
// *CredentialUnavailableError, the backend's own error).
func CheckProvider(provider string, settings map[string]string, opts ...Option) error {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	_, err := preflight(provider, settings, o)
	return err
}

// preflight runs every refusal the open path makes before it reads a
// credential file, and returns the resolved provider. New, OpenStore and
// CheckProvider share it, so a configuration-load answer and an open-time
// answer cannot differ.
func preflight(provider string, settings map[string]string, o options) (registeredProvider, error) {
	if provider == "" {
		return registeredProvider{}, storage.ErrInvalidPath
	}
	if _, archive := archiveProviders[provider]; archive {
		return registeredProvider{}, &ArchiveTierUnsupportedError{Provider: provider}
	}
	// A registered creator need not delegate to a go-objstore Configure, so
	// an inline credential is refused here, before any provider sees it.
	if err := RejectCredentialSettings(settings); err != nil {
		return registeredProvider{}, err
	}
	// The provider is resolved once, and an unknown one refused before any
	// credential file is read: the declaration checked below and the creator
	// that opens the store are one registration, whatever RegisterProvider
	// does meanwhile.
	resolved, known := resolveProvider(provider)
	if o.providerResolved != nil {
		o.providerResolved(provider)
	}
	if !known {
		return registeredProvider{}, &UnsupportedProviderError{Provider: provider}
	}
	if err := checkCredentialUse(provider, resolved.reads, o.credentials); err != nil {
		return registeredProvider{}, err
	}
	if err := o.credentials.Validate(); err != nil {
		return registeredProvider{}, err
	}
	return resolved, nil
}
