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

package dektest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
)

// KeyWrapProvider is a same-shaped keywrap.Provider test double: it "wraps" by
// copying bytes verbatim.
type KeyWrapProvider struct{}

// Compile-time check that the fake satisfies the seam.
var _ keywrap.Provider = KeyWrapProvider{}

// ProviderID implements keywrap.Provider.
func (KeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

// Wrap implements keywrap.Provider.
func (KeyWrapProvider) Wrap(_ context.Context, _ string, key []byte) ([]byte, error) {
	return append(make([]byte, 0, len(key)), key...), nil
}

// Unwrap implements keywrap.Provider.
func (KeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	return append(make([]byte, 0, len(wrapped)), wrapped...), nil
}

// KeyWrapRegistry returns a Registry whose "software" entry is KeyWrapProvider,
// so a test gets a fully working DEK keyring with no filesystem key directory.
func KeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return KeyWrapProvider{}, nil
	})
	return r
}
