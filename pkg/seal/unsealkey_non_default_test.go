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
	"bytes"
	"context"
	"errors"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestWrappedRootKey_NonDefaultRoundTripsAfterReopen: the root key of a Shamir
// barrier keyed under an AEAD that is not the default is recovered by a barrier
// opened later over the same backend, which wraps with the default. In FIPS
// mode the barrier is not keyed.
func TestWrappedRootKey_NonDefaultRoundTripsAfterReopen(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryBackend()
	f := &holderFixture{
		t:        t,
		b:        newShamirNode(t, base, 2, 3),
		dist:     newCaptureDistributor(holderNames(3)...),
		verifier: newTestVerifier(),
	}
	f.b.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	f.b.SetCeremonyDistributor(f.dist)
	f.b.SetHolderVerifier(f.verifier)

	_, err := f.b.InitializeShamir(ctx, "")
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS {
			t.Fatalf("InitializeShamir in FIPS mode: %v, want the FIPS refusal", err)
		}
		for _, path := range []string{"root-key", WrappedRootKeyPath("root-key")} {
			if ok, err := base.Exists(ctx, path); err != nil || ok {
				t.Errorf("%s stored by a refused initialization: %t, %v", path, ok, err)
			}
		}
		return
	}
	if err != nil {
		t.Fatalf("InitializeShamir: %v", err)
	}
	rootKey := rootKeyOf(t, f.b)

	f.b = newShamirNode(t, base, 2, 3)
	f.b.SetHolderVerifier(f.verifier)
	wrapped, _, _, err := f.b.loadWrapped(ctx, DomainUnseal)
	if err != nil {
		t.Fatalf("loadWrapped: %v", err)
	}
	h, _, err := algparams.Parse(wrapped.Header)
	if want := (algparams.Header{AEAD: algparams.ChaCha20Poly1305}); err != nil || h != want {
		t.Fatalf("header = %+v, %v; want %+v", h, err, want)
	}
	if o := f.quorum(DomainUnseal, OpUnseal, holderNames(3)[:2]...); !o.Complete || f.b.IsSealed() {
		t.Fatalf("the reopened barrier did not unseal: %+v", o)
	}
	if !bytes.Equal(rootKeyOf(t, f.b), rootKey) {
		t.Error("the reopened barrier has another root key")
	}
}

// TestUnsealKeyCheck_NonDefaultKDFVerifies: a node that selects no KDF of its
// own is armed with a check value another node derived with HKDF-SHA-512, at
// initialization and at a rekey. It refuses a quorum of another share set and
// is keyed by the right one.
func TestUnsealKeyCheck_NonDefaultKDFVerifies(t *testing.T) {
	ctx := context.Background()
	f := &holderFixture{
		t:        t,
		b:        newShamirNode(t, NewMemoryBackend(), 2, 3),
		dist:     newCaptureDistributor(holderNames(3)...),
		verifier: newTestVerifier(),
	}
	f.b.algorithms = algparams.Selection{KDF: algparams.HKDFSHA512}
	f.b.SetCeremonyDistributor(f.dist)
	f.b.SetHolderVerifier(f.verifier)

	verify := func(t *testing.T) {
		t.Helper()
		h, digest, err := algparams.Parse(f.params.UnsealKeyCheck)
		want := algparams.Header{KDF: algparams.HKDFSHA512, KDFOutputLength: unsealKeyDigestSize}
		if err != nil || h != want || len(digest) != unsealKeyDigestSize {
			t.Fatalf("header = %+v with a digest of %d bytes, %v; want %+v", h, len(digest), err, want)
		}
		if len(f.params.UnsealKeyCheck) != UnsealKeyCheckSize {
			t.Fatalf("check value is %d bytes, want %d", len(f.params.UnsealKeyCheck), UnsealKeyCheckSize)
		}

		n := newArmedNode(t, f)
		other := newHolderFixture(t, 2, 3)
		if _, err := n.submit("h1", other.dist.share(DomainUnseal, "h1")); err != nil {
			t.Fatal(err)
		}
		var mismatch *UnsealKeyCheckMismatchError
		if _, err := n.submit("h2", other.dist.share(DomainUnseal, "h2")); !errors.As(err, &mismatch) || n.keyed() {
			t.Fatalf("wrong share set = %v, keyed %t; want UnsealKeyCheckMismatchError", err, n.keyed())
		}
		if _, err := n.submit("h1", f.dist.share(DomainUnseal, "h1")); err != nil {
			t.Fatal(err)
		}
		if o, err := n.submit("h3", f.dist.share(DomainUnseal, "h3")); err != nil || !o.Complete || n.b.IsSealed() {
			t.Fatalf("right share set = %+v, %v; sealed %t", o, err, n.b.IsSealed())
		}
	}

	var err error
	if f.params, err = f.b.InitializeShamir(ctx, ""); err != nil {
		t.Fatalf("InitializeShamir: %v", err)
	}
	t.Run("initialization", verify)

	if _, err := f.b.StartRekey(ctx, DomainUnseal, RekeyParams{}); err != nil {
		t.Fatalf("StartRekey: %v", err)
	}
	o := f.quorum(DomainUnseal, OpRekey, holderNames(3)[:2]...)
	if !o.Complete || o.Rekey == nil || bytes.Equal(o.Rekey.UnsealKeyCheck, f.params.UnsealKeyCheck) {
		t.Fatalf("rekey = %+v, want a new check value", o)
	}
	f.params = o.Rekey
	t.Run("rekey", verify)
}

// TestReopenKeyed_KeepsAlgorithmSelection: the barrier that replaces this one
// after an encryption migration wraps its root key with the same AEAD.
func TestReopenKeyed_KeepsAlgorithmSelection(t *testing.T) {
	b := newShamirNode(t, NewMemoryBackend(), 2, 3)
	b.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	strategy, err := NewShamirStrategy(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := b.ReopenKeyed(context.Background(), strategy, Credentials{})
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	if reopened.algorithms != b.algorithms {
		t.Errorf("selection = %+v, want %+v", reopened.algorithms, b.algorithms)
	}
}
