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

package keywrap

import (
	"bytes"
	"context"
	"errors"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestSoftwareWrap_NonDefaultRoundTripsAfterReopen: a key wrapped under an AEAD
// that is not the default names it, and a provider opened later over the same
// directory, which wraps with the default, unwraps it. In FIPS mode nothing is
// wrapped.
func TestSoftwareWrap_NonDefaultRoundTripsAfterReopen(t *testing.T) {
	ctx := context.Background()
	p, dir := newTestProvider(t)
	p.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	keyName := writeKeyFile(t, dir, "backup.key", 32, 0x21)
	dek := bytes.Repeat([]byte{0x5a}, 32)

	wrapped, err := p.Wrap(ctx, keyName, dek)
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS || wrapped != nil {
			t.Fatalf("Wrap in FIPS mode = %x, %v; want the FIPS refusal alone", wrapped, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	header, _, err := algparams.Parse(wrapped)
	if want := (algparams.Header{AEAD: algparams.ChaCha20Poly1305}); err != nil || header != want {
		t.Fatalf("header = %+v, %v; want %+v", header, err, want)
	}

	reopened, err := NewSoftwareProvider(dir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	if got, err := reopened.Unwrap(ctx, keyName, wrapped); err != nil || !bytes.Equal(got, dek) {
		t.Fatalf("Unwrap after a reopen = %x, %v; want %x", got, err, dek)
	}
	byDefault, err := reopened.Wrap(ctx, keyName, dek)
	if err != nil {
		t.Fatalf("Wrap after a reopen: %v", err)
	}
	if !bytes.HasPrefix(byDefault, wrapHeader(t)) {
		t.Error("the reopened provider does not wrap with the default")
	}
}
