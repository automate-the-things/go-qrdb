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
	"crypto/cipher"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestSoftwareWrap_HeaderAuthenticated: a wrapped key starts with the header
// that names its AEAD, and the header is authenticated. One that still parses
// but is not the one the key was wrapped with opens nothing.
func TestSoftwareWrap_HeaderAuthenticated(t *testing.T) {
	ctx := context.Background()
	p, dir := newTestProvider(t)
	keyName := writeKeyFile(t, dir, "backup.key", 32, 0x21)
	dek := bytes.Repeat([]byte{0x5a}, 32)

	wrapped, err := p.Wrap(ctx, keyName, dek)
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	header, sealed, err := algparams.Parse(wrapped)
	if err != nil {
		t.Fatalf("Parse(wrapped): %v", err)
	}
	if want := (algparams.Header{AEAD: algparams.AES256GCM}); header != want {
		t.Fatalf("header = %+v, want %+v", header, want)
	}
	if want := 12 + len(dek) + 16; len(sealed) != want {
		t.Fatalf("%d bytes after the header, want nonce, ciphertext and tag: %d", len(sealed), want)
	}

	// The same AEAD, so only the associated data tells the two apart.
	other, err := algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256}.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	_, err = p.Unwrap(ctx, keyName, append(other, sealed...))
	var failed *UnwrapFailedError
	if !errors.As(err, &failed) {
		t.Fatalf("Unwrap under a changed header err = %v, want *UnwrapFailedError", err)
	}

	got, err := p.Unwrap(ctx, keyName, wrapped)
	if err != nil {
		t.Fatalf("Unwrap: %v", err)
	}
	if !bytes.Equal(got, dek) {
		t.Fatal("Unwrap returned a different key")
	}
}

// sealArgsAEAD records whether Seal was handed one array as both dst and
// associated data.
type sealArgsAEAD struct {
	cipher.AEAD
	overlap bool
}

func (a *sealArgsAEAD) Seal(dst, nonce, plaintext, additionalData []byte) []byte {
	a.overlap = len(dst) > 0 && len(additionalData) > 0 && &dst[0] == &additionalData[0]
	return a.AEAD.Seal(dst, nonce, plaintext, additionalData)
}

// TestSoftwareWrap_SealArgumentsDoNotOverlap: cipher.AEAD does not allow dst
// and the associated data to overlap, and the header is both.
func TestSoftwareWrap_SealArgumentsDoNotOverlap(t *testing.T) {
	p, dir := newTestProvider(t)
	keyName := writeKeyFile(t, dir, "backup.key", 32, 0x21)
	spy := &sealArgsAEAD{}
	orig := newAEAD
	t.Cleanup(func() { newAEAD = orig })
	newAEAD = func(h algparams.Header, key []byte) (cipher.AEAD, error) {
		aead, err := orig(h, key)
		spy.AEAD = aead
		return spy, err
	}

	if _, err := p.Wrap(context.Background(), keyName, bytes.Repeat([]byte{0x5a}, 32)); err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	if spy.AEAD == nil {
		t.Fatal("Wrap did not build its AEAD through newAEAD")
	}
	if spy.overlap {
		t.Fatal("Wrap passed Seal the same array as dst and as associated data")
	}
}

// TestSoftwareUnwrap_RefusesHeaderlessBlob: a wrapped key whose header is
// absent, cut short or not one this build can use is refused with the header's
// own typed error. The earlier form, sealed under the right key with no
// header, is refused like any other.
func TestSoftwareUnwrap_RefusesHeaderlessBlob(t *testing.T) {
	ctx := context.Background()
	p, dir := newTestProvider(t)
	keyName := writeKeyFile(t, dir, "backup.key", 32, 0x31)
	key := make([]byte, 32)
	for i := range key {
		key[i] = 0x31 + byte(i)
	}
	aead, err := algparams.Header{AEAD: algparams.AES256GCM}.NewAEAD(key)
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	// The nonce comes first and is random, so draw until it cannot be read
	// as a header version.
	earlier := aead.Seal(nil, nil, make([]byte, 32), nil)
	for earlier[0] == wrapHeader(t)[0] {
		earlier = aead.Seal(nil, nil, make([]byte, 32), nil)
	}
	macOnly, err := algparams.Header{MAC: algparams.HMACSHA256}.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	unknown := bytes.Replace(wrapHeader(t), []byte("AES-256-GCM"), []byte("AES-256-XYZ"), 1)

	isMissing := func(err error) bool { var e *algparams.MissingHeaderError; return errors.As(err, &e) }
	isMalformed := func(err error) bool { var e *algparams.MalformedHeaderError; return errors.As(err, &e) }
	isUnsupported := func(err error) bool { var e *algparams.UnsupportedAlgorithmError; return errors.As(err, &e) }
	for name, tc := range map[string]struct {
		wrapped []byte
		want    func(error) bool
	}{
		"empty":             {nil, isMissing},
		"earlier form":      {earlier, isMissing},
		"header cut short":  {wrapHeader(t)[:5], isMalformed},
		"unknown algorithm": {append(unknown, earlier...), isUnsupported},
		"no AEAD named":     {append(macOnly, earlier...), isUnsupported},
	} {
		// The refusal does not depend on the key: a key file that is not
		// there would fail with *KeyAccessError if it were read first.
		for _, ref := range []string{keyName, "absent.key"} {
			got, err := p.Unwrap(ctx, ref, tc.wrapped)
			if !tc.want(err) {
				t.Errorf("%s, %s: Unwrap err = %v (%T), want the header's typed error", name, ref, err, err)
			}
			if got != nil {
				t.Errorf("%s, %s: a refused Unwrap returned %d bytes", name, ref, len(got))
			}
		}
	}
}
