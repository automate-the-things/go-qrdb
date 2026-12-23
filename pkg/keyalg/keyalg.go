// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package keyalg names the key algorithms go-qrdb's software key code can
// generate, and generates, encodes and decodes keys of each. It is the one
// place that maps an algorithm's name to a key type, so a caller that takes
// the algorithm as a parameter needs no switch of its own.
package keyalg

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
)

// Algorithm is the name of a key algorithm. The zero value names none, and
// every function here refuses it.
type Algorithm string

// The algorithms the software implementation supports.
const (
	ECDSAP256 Algorithm = "ecdsa-p256"
	ECDSAP384 Algorithm = "ecdsa-p384"
	ECDSAP521 Algorithm = "ecdsa-p521"
	Ed25519   Algorithm = "ed25519"
	MLDSA44   Algorithm = "ml-dsa-44"
	MLDSA65   Algorithm = "ml-dsa-65"
	MLDSA87   Algorithm = "ml-dsa-87"
)

// PEM block types of the two private-key encodings.
const (
	pemTypeSEC1  = "EC PRIVATE KEY"
	pemTypePKCS8 = "PRIVATE KEY"
)

// Parse returns the Algorithm name names, or *UnsupportedError. Names match
// exactly: there is no case folding and no default for an empty name.
func Parse(name string) (Algorithm, error) {
	switch a := Algorithm(name); a {
	case ECDSAP256, ECDSAP384, ECDSAP521, Ed25519, MLDSA44, MLDSA65, MLDSA87:
		return a, nil
	default:
		return "", &UnsupportedError{Name: name}
	}
}

// PostQuantum reports whether a is a post-quantum signature algorithm.
func (a Algorithm) PostQuantum() bool {
	return a == MLDSA44 || a == MLDSA65 || a == MLDSA87
}

// Generate returns a new private key of algorithm a. ML-DSA fails under the
// FIPS 140-3 Go Cryptographic Module v1.0.0, which does not contain it.
func Generate(a Algorithm) (crypto.Signer, error) {
	switch a {
	case ECDSAP256:
		return generateECDSA(a, elliptic.P256())
	case ECDSAP384:
		return generateECDSA(a, elliptic.P384())
	case ECDSAP521:
		return generateECDSA(a, elliptic.P521())
	case Ed25519:
		_, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, &KeyError{Op: "generate " + string(a), Err: err}
		}
		return key, nil
	case MLDSA44:
		return generateMLDSA(a, mldsa.MLDSA44())
	case MLDSA65:
		return generateMLDSA(a, mldsa.MLDSA65())
	case MLDSA87:
		return generateMLDSA(a, mldsa.MLDSA87())
	default:
		return nil, &UnsupportedError{Name: string(a)}
	}
}

func generateECDSA(a Algorithm, curve elliptic.Curve) (crypto.Signer, error) {
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		return nil, &KeyError{Op: "generate " + string(a), Err: err}
	}
	return key, nil
}

func generateMLDSA(a Algorithm, params mldsa.Parameters) (crypto.Signer, error) {
	key, err := mldsa.GenerateKey(params)
	if err != nil {
		return nil, &KeyError{Op: "generate " + string(a), Err: err}
	}
	return key, nil
}

// Of returns the algorithm of pub, or *UnsupportedError when the software
// implementation has none for it (RSA, ECDSA on P-224, a foreign type).
func Of(pub crypto.PublicKey) (Algorithm, error) {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		switch k.Curve {
		case elliptic.P256():
			return ECDSAP256, nil
		case elliptic.P384():
			return ECDSAP384, nil
		case elliptic.P521():
			return ECDSAP521, nil
		}
	case ed25519.PublicKey:
		return Ed25519, nil
	case *mldsa.PublicKey:
		switch k.Parameters() {
		case mldsa.MLDSA44():
			return MLDSA44, nil
		case mldsa.MLDSA65():
			return MLDSA65, nil
		case mldsa.MLDSA87():
			return MLDSA87, nil
		}
	}
	return "", &UnsupportedError{Name: fmt.Sprintf("%T", pub)}
}

// MarshalPrivateKey returns key's DER encoding: SEC 1 for an ECDSA key, the
// encoding go-qrdb has always stored one in, and PKCS #8 for every other
// type. The caller owns the bytes and wipes them.
func MarshalPrivateKey(key crypto.Signer) ([]byte, error) {
	block, err := marshal(key)
	if err != nil {
		return nil, err
	}
	return block.Bytes, nil
}

// EncodePrivateKeyPEM returns key's PEM encoding: an "EC PRIVATE KEY" block
// for an ECDSA key and a "PRIVATE KEY" block for every other type.
func EncodePrivateKeyPEM(key crypto.Signer) ([]byte, error) {
	block, err := marshal(key)
	if err != nil {
		return nil, err
	}
	defer clear(block.Bytes)
	return pem.EncodeToMemory(block), nil
}

func marshal(key crypto.Signer) (*pem.Block, error) {
	if ec, ok := key.(*ecdsa.PrivateKey); ok {
		der, err := x509.MarshalECPrivateKey(ec)
		if err != nil {
			return nil, &KeyError{Op: "encode", Err: err}
		}
		return &pem.Block{Type: pemTypeSEC1, Bytes: der}, nil
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, &KeyError{Op: "encode", Err: err}
	}
	return &pem.Block{Type: pemTypePKCS8, Bytes: der}, nil
}

// ParsePrivateKey decodes a DER private key in either encoding
// MarshalPrivateKey writes. It refuses a key whose algorithm Of does not
// name.
func ParsePrivateKey(der []byte) (crypto.Signer, error) {
	var signer crypto.Signer
	if ec, err := x509.ParseECPrivateKey(der); err == nil {
		signer = ec
	} else {
		parsed, pkcs8Err := x509.ParsePKCS8PrivateKey(der)
		if pkcs8Err != nil {
			return nil, &KeyError{Op: "decode", Err: pkcs8Err}
		}
		key, ok := parsed.(crypto.Signer)
		if !ok {
			return nil, &UnsupportedError{Name: fmt.Sprintf("%T", parsed)}
		}
		signer = key
	}
	if _, err := Of(signer.Public()); err != nil {
		return nil, err
	}
	return signer, nil
}

// PublicKeysEqual reports whether a and b are the same public key. A key
// type with no Equal method is equal to nothing.
func PublicKeysEqual(a, b crypto.PublicKey) bool {
	k, ok := a.(interface{ Equal(crypto.PublicKey) bool })
	return ok && k.Equal(b)
}

// LeafKeyUsage returns the key usage of a TLS leaf whose key is pub.
// keyEncipherment is set only for the ECDSA and RSA leaves that have always
// carried it: RFC 8410 section 5 (Ed25519) and RFC 9881 section 5 (ML-DSA)
// forbid it on a signature-only key.
func LeafKeyUsage(pub crypto.PublicKey) x509.KeyUsage {
	switch pub.(type) {
	case ed25519.PublicKey, *mldsa.PublicKey:
		return x509.KeyUsageDigitalSignature
	default:
		return x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment
	}
}
