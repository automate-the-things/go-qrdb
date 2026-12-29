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

package server

import (
	"testing"

	qrdbserver "github.com/jeremyhahn/go-qrdb/pkg/server"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// stubKeyWrap is a KeyWrapProvider that is carried, never called: the
// embedded interface panics on any call, which the test below must not make.
type stubKeyWrap struct{ sdk.KeyWrapProvider }

func TestWithKeyWrapProvider_ReachesCryptoOptions(t *testing.T) {
	kek := &stubKeyWrap{}
	got := qrdbserver.ResolveCryptoOptions(WithKeyWrapProvider(kek))
	if got.KeyWrapProvider != kek {
		t.Fatalf("KeyWrapProvider = %v, want the provider passed in", got.KeyWrapProvider)
	}
}

func TestWithKeyWrapRegistry_ReachesCryptoOptions(t *testing.T) {
	registry := sdk.NewKeyWrapRegistry()
	got := qrdbserver.ResolveCryptoOptions(WithKeyWrapRegistry(registry))
	if got.KeyWrapRegistry != registry {
		t.Fatalf("KeyWrapRegistry = %v, want the registry passed in", got.KeyWrapRegistry)
	}
}
