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

// stubHeadSigners is a HeadSignerProvider that is carried, never called: the
// embedded interface panics on any call, which the tests below must not make.
type stubHeadSigners struct{ sdk.HeadSignerProvider }

func TestWithHeadSignerProvider_ReachesCryptoOptions(t *testing.T) {
	signers := &stubHeadSigners{}
	got := qrdbserver.ResolveCryptoOptions(WithHeadSignerProvider(signers))
	if got.HeadSignerProvider != signers {
		t.Fatalf("HeadSignerProvider = %v, want the provider passed in", got.HeadSignerProvider)
	}
}

func TestWithHeadSignerProvider_NilKeepsTheSoftwareDefault(t *testing.T) {
	got := qrdbserver.ResolveCryptoOptions(WithHeadSignerProvider(&stubHeadSigners{}), WithHeadSignerProvider(nil))
	if got.HeadSignerProvider != nil {
		t.Fatalf("HeadSignerProvider = %v, want nil (the software default)", got.HeadSignerProvider)
	}
}
