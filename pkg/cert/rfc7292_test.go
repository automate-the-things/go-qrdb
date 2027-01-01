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

package cert

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"testing"
	"unicode/utf16"

	"software.sslmate.com/src/go-pkcs12"
)

// The structures of RFC 7292 section 4, as far as the integrity check needs
// them.
type (
	pfxPDU struct {
		Version  int
		AuthSafe pfxContentInfo
		MacData  pfxMacData `asn1:"optional"`
	}
	pfxContentInfo struct {
		ContentType asn1.ObjectIdentifier
		Content     asn1.RawValue `asn1:"tag:0,explicit,optional"`
	}
	pfxMacData struct {
		Mac        pfxDigestInfo
		MacSalt    []byte
		Iterations int `asn1:"optional,default:1"`
	}
	pfxDigestInfo struct {
		Algorithm pkix.AlgorithmIdentifier
		Digest    []byte
	}
)

var (
	oidPKCS7Data = asn1.ObjectIdentifier{1, 2, 840, 113549, 1, 7, 1}
	oidSHA256    = asn1.ObjectIdentifier{2, 16, 840, 1, 101, 3, 4, 2, 1}
)

// bmpPassword is a password as RFC 7292 appendix B.1 has it: a BMPString, two
// bytes for each character, with two zero bytes at the end.
func bmpPassword(password string) []byte {
	var out []byte
	for _, u := range utf16.Encode([]rune(password)) {
		out = append(out, byte(u>>8), byte(u))
	}
	return append(out, 0, 0)
}

// appendixBKey derives n bytes of the purpose id with SHA-256 as RFC 7292
// appendix B.2 states it. Step 6A is the text of the verified erratum 4356:
// A_i = H^r(D || I), over the string I and not over the digit 1.
func appendixBKey(id byte, password, salt []byte, iterations, n int) []byte {
	const v = sha256.BlockSize
	fill := func(s []byte) []byte { // steps 2 and 3
		if len(s) == 0 {
			return nil
		}
		size := v * ((len(s) + v - 1) / v)
		return bytes.Repeat(s, size/len(s)+1)[:size]
	}
	d := bytes.Repeat([]byte{id}, v)
	i := append(fill(salt), fill(password)...)
	var out []byte
	for len(out) < n {
		a := sha256.Sum256(append(bytes.Clone(d), i...))
		for r := 1; r < iterations; r++ {
			a = sha256.Sum256(a[:])
		}
		out = append(out, a[:]...)
		b := new(big.Int).SetBytes(bytes.Repeat(a[:], v/len(a)))
		b.Add(b, big.NewInt(1))
		mod := new(big.Int).Lsh(big.NewInt(1), 8*v)
		for j := 0; j < len(i); j += v { // step 6C
			sum := new(big.Int).SetBytes(i[j : j+v])
			sum.Add(sum, b).Mod(sum, mod).FillBytes(i[j : j+v])
		}
	}
	return out[:n]
}

// unmarshalAll parses der into out and refuses trailing bytes.
func unmarshalAll(t *testing.T, der []byte, out any) {
	t.Helper()
	if rest, err := asn1.Unmarshal(der, out); err != nil || len(rest) != 0 {
		t.Fatalf("parse %T: %v, %d trailing bytes", out, err, len(rest))
	}
}

// TestEncodePKCS12_IntegrityCheckFollowsRFC7292 computes the integrity check
// of an archive without the library that wrote it: HMAC-SHA-256 over the
// contents of the authenticated safe (section 5.1, step 5), with a key derived
// by appendix B with ID 3 from the password as a BMPString.
func TestEncodePKCS12_IntegrityCheckFollowsRFC7292(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := selfSignedFor(t, key)
	for _, passphrase := range []string{"correct horse", "p\u00e4ssw\u00f6rd \u20ac"} {
		t.Run(passphrase, func(t *testing.T) {
			p12, err := EncodePKCS12(certPEM, pkcs8PEM(t, key), certPEM, passphrase)
			if fips140.Enforced() {
				var fipsErr *PKCS12FIPSUnavailableError
				if !errors.As(err, &fipsErr) {
					t.Fatalf("EncodePKCS12 under fips140=only = %v, want *PKCS12FIPSUnavailableError", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("EncodePKCS12: %v", err)
			}

			var pfx pfxPDU
			unmarshalAll(t, p12, &pfx)
			if pfx.Version != 3 {
				t.Errorf("PFX version = %d, want 3 (section 4)", pfx.Version)
			}
			if !pfx.AuthSafe.ContentType.Equal(oidPKCS7Data) {
				t.Fatalf("authSafe content type = %v, want data: password integrity mode", pfx.AuthSafe.ContentType)
			}
			var safe []byte
			unmarshalAll(t, pfx.AuthSafe.Content.Bytes, &safe)

			mac := pfx.MacData
			if !mac.Mac.Algorithm.Algorithm.Equal(oidSHA256) {
				t.Fatalf("MAC digest = %v, want SHA-256", mac.Mac.Algorithm.Algorithm)
			}
			if len(mac.MacSalt) < 8 || mac.Iterations < 1000 {
				t.Errorf("MAC salt of %d bytes and %d iterations, want at least 8 and 1000", len(mac.MacSalt), mac.Iterations)
			}
			macKey := appendixBKey(3, bmpPassword(passphrase), mac.MacSalt, mac.Iterations, sha256.Size)
			h := hmac.New(sha256.New, macKey)
			h.Write(safe)
			if want := h.Sum(nil); !hmac.Equal(mac.Mac.Digest, want) {
				t.Fatalf("MAC = %x, want %x", mac.Mac.Digest, want)
			}
		})
	}
}

// TestEncodePKCS12_ArchiveReadsBack: the archive holds the key, its
// certificate and the CA certificate, and opens with its own password only.
func TestEncodePKCS12_ArchiveReadsBack(t *testing.T) {
	if fips140.Enforced() {
		return // refused outright: TestEncodePKCS12_IntegrityCheckFollowsRFC7292
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, caPEM := selfSignedFor(t, key), selfSignedFor(t, caKey)
	const passphrase = "p\u00e4ssw\u00f6rd"
	p12, err := EncodePKCS12(certPEM, pkcs8PEM(t, key), caPEM, passphrase)
	if err != nil {
		t.Fatalf("EncodePKCS12: %v", err)
	}

	gotKey, leaf, chain, err := pkcs12.DecodeChain(p12, passphrase)
	if err != nil {
		t.Fatalf("DecodeChain: %v", err)
	}
	if !key.Equal(gotKey) {
		t.Error("the archive holds another private key")
	}
	leafDER, _ := pem.Decode(certPEM)
	caDER, _ := pem.Decode(caPEM)
	if !bytes.Equal(leaf.Raw, leafDER.Bytes) {
		t.Error("the archive holds another certificate")
	}
	if len(chain) != 1 || !bytes.Equal(chain[0].Raw, caDER.Bytes) {
		t.Errorf("the archive holds %d CA certificates, want the one given", len(chain))
	}
	if _, _, _, err := pkcs12.DecodeChain(p12, "password"); !errors.Is(err, pkcs12.ErrIncorrectPassword) {
		t.Errorf("DecodeChain with another password = %v, want ErrIncorrectPassword", err)
	}
}
