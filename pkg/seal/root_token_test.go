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
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

func TestRootToken_CarriesHeaderInsideMAC(t *testing.T) {
	key := bytes.Repeat([]byte{3}, rootTokenSize)
	buf, err := secure.NewBufferFromBytes(bytes.Clone(key))
	if err != nil {
		t.Fatal(err)
	}
	defer buf.Destroy()
	want := algparams.Header{MAC: algparams.HMACSHA256}

	// A minted token starts with the header.
	minted, err := deriveRootToken(algparams.Selection{}, buf)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := hex.DecodeString(minted.Token)
	if err != nil {
		t.Fatal(err)
	}
	h, mac, err := algparams.Parse(raw)
	if err != nil || h != want || len(mac) != sha256.Size {
		t.Fatalf("token header = %+v, a MAC of %d bytes, %v; want %+v and %d", h, len(mac), err, want, sha256.Size)
	}

	// Under a known nonce the MAC is the one over the header, the nonce and
	// the label, and not the one over the nonce and the label alone.
	nonce := bytes.Repeat([]byte{9}, rootTokenSize)
	token, err := rootTokenBytes(want, buf, nonce)
	if err != nil {
		t.Fatal(err)
	}
	header, err := want.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	over := func(parts ...[]byte) []byte {
		m := hmac.New(sha256.New, key)
		m.Write(bytes.Join(parts, nil))
		return m.Sum(nil)
	}
	label := []byte("go-qrdb/root-token/v2")
	if !bytes.Equal(token, append(bytes.Clone(header), over(header, nonce, label)...)) {
		t.Fatal("the token is not the header and the MAC over header, nonce and label")
	}
	if bytes.HasSuffix(token, over(nonce, label)) {
		t.Fatal("the MAC does not cover the header")
	}
}

// TestRootToken_NonDefaultMAC: the token a quorum mints on a barrier that
// selects HMAC-SHA-512 names it and carries a MAC of its size.
func TestRootToken_NonDefaultMAC(t *testing.T) {
	f := newHolderFixture(t, 2, 3)
	f.b.algorithms = algparams.Selection{MAC: algparams.HMACSHA512}
	o := f.quorum(DomainUnseal, OpRootToken, "h1", "h2")
	if o.RootToken == nil {
		t.Fatalf("no root token at the threshold: %+v", o)
	}
	raw, err := hex.DecodeString(o.RootToken.Token)
	if err != nil {
		t.Fatal(err)
	}
	h, mac, err := algparams.Parse(raw)
	if want := (algparams.Header{MAC: algparams.HMACSHA512}); err != nil || h != want || len(mac) != sha512.Size {
		t.Fatalf("token header = %+v, a MAC of %d bytes, %v; want %+v and %d", h, len(mac), err, want, sha512.Size)
	}

	nonce := bytes.Repeat([]byte{9}, rootTokenSize)
	buf, err := secure.NewBufferFromBytes(rootKeyOf(t, f.b))
	if err != nil {
		t.Fatal(err)
	}
	defer buf.Destroy()
	token, err := rootTokenBytes(h, buf, nonce)
	if err != nil {
		t.Fatal(err)
	}
	header := raw[:len(raw)-sha512.Size]
	m := hmac.New(sha512.New, rootKeyOf(t, f.b))
	m.Write(bytes.Join([][]byte{header, nonce, []byte("go-qrdb/root-token/v2")}, nil))
	if !bytes.Equal(token, m.Sum(bytes.Clone(header))) {
		t.Fatal("the token is not the header and the HMAC-SHA-512 over header, nonce and label")
	}
}

func TestRootToken_Refusals(t *testing.T) {
	buf, err := secure.NewBufferFromBytes(bytes.Repeat([]byte{3}, rootTokenSize))
	if err != nil {
		t.Fatal(err)
	}
	var unsupported *algparams.UnsupportedAlgorithmError
	if _, err := rootTokenBytes(algparams.Header{MAC: "HMAC-SHA-999"}, buf, nil); !errors.As(err, &unsupported) {
		t.Fatalf("a MAC this build does not have = %v, want UnsupportedAlgorithmError", err)
	}
	kdfOnly := algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: 32}
	if _, err := rootTokenBytes(kdfOnly, buf, nil); !errors.As(err, &unsupported) || unsupported.Use != "MAC" {
		t.Fatalf("a header without a MAC = %v, want UnsupportedAlgorithmError", err)
	}
	buf.Destroy()
	if _, err := deriveRootToken(algparams.Selection{}, buf); !errors.Is(err, ErrRootTokenVerificationFailed) {
		t.Fatalf("a destroyed root key = %v, want ErrRootTokenVerificationFailed", err)
	}
}
