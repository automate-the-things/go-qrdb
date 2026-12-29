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

package keydelivery

import (
	"bytes"
	"crypto"
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/mlkem"
	"crypto/rand"
	"errors"
	"testing"
)

// deviceKX is an ecdh.KeyExchanger that counts the key agreements it
// performs, standing in for a hardware-held key: the decrypter only ever
// asks it to agree, never for the scalar.
type deviceKX struct {
	key *ecdh.PrivateKey
	ops int
}

func (d *deviceKX) PublicKey() *ecdh.PublicKey { return d.key.PublicKey() }
func (d *deviceKX) Curve() ecdh.Curve          { return d.key.Curve() }
func (d *deviceKX) ECDH(p *ecdh.PublicKey) ([]byte, error) {
	d.ops++
	return d.key.ECDH(p)
}

// devicePQ is a crypto.Decapsulator that counts decapsulations.
type devicePQ struct {
	key crypto.Decapsulator
	ops int
}

func (d *devicePQ) Encapsulator() crypto.Encapsulator { return d.key.Encapsulator() }
func (d *devicePQ) Decapsulate(ct []byte) ([]byte, error) {
	d.ops++
	return d.key.Decapsulate(ct)
}

// newDevicePQ generates an ML-KEM key of the given parameter set, 768 or 1024,
// held by a devicePQ.
func newDevicePQ(t *testing.T, params int) *devicePQ {
	t.Helper()
	var (
		key crypto.Decapsulator
		err error
	)
	switch params {
	case 768:
		key, err = mlkem.GenerateKey768()
	case 1024:
		key, err = mlkem.GenerateKey1024()
	default:
		t.Fatalf("no ML-KEM-%d", params)
	}
	if err != nil {
		t.Fatal(err)
	}
	return &devicePQ{key: key}
}

// TestNewDecrypter_DHKEMOpensThroughTheDevice seals to a device-held DHKEM
// key and opens through NewDecrypter: the device performs the agreement.
func TestNewDecrypter_DHKEMOpensThroughTheDevice(t *testing.T) {
	for _, tc := range []struct {
		name  string
		curve ecdh.Curve
	}{{KEMP256, ecdh.P256()}, {KEMP384, ecdh.P384()}, {KEMX25519, ecdh.X25519()}} {
		t.Run(tc.name, func(t *testing.T) {
			if requireRefusedInFIPSMode(t, tc.name) {
				return
			}
			s, err := LookupSuite(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			key, err := tc.curve.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			device := &deviceKX{key: key}
			payload, err := s.Seal(key.PublicKey().Bytes(), []byte("info"), []byte("share"))
			if err != nil {
				t.Fatal(err)
			}
			dec, err := NewDecrypter(tc.name, device, nil)
			if err != nil {
				t.Fatal(err)
			}
			pt, err := s.Open(dec, []byte("info"), payload)
			if err != nil || !bytes.Equal(pt, []byte("share")) {
				t.Fatalf("Open = %q, %v", pt, err)
			}
			if device.ops == 0 {
				t.Fatal("the device was never asked to agree: the key was used in process")
			}
		})
	}
}

// requireRefusedInFIPSMode reports whether FIPS mode is on and suite name is
// not approved, and in that case asserts what a FIPS deployment does with it:
// LookupSuite and NewDecrypter both refuse the name with SuiteNotApprovedError
// before any key is examined. The caller's device round trip is then not
// reachable in this mode -- under GODEBUG=fips140=only crypto/ecdh refuses to
// generate the X25519 key it would need -- so the refusal IS the behaviour
// under test, not a skip.
func requireRefusedInFIPSMode(t *testing.T, name string) bool {
	t.Helper()
	s, ok := suites[name]
	if !ok {
		t.Fatalf("suite %q is not registered", name)
	}
	if s.fipsApproved || !fipsMode() {
		return false
	}
	var notApproved *SuiteNotApprovedError
	if _, err := LookupSuite(name); !errors.As(err, &notApproved) {
		t.Fatalf("LookupSuite(%q) in FIPS mode = %v, want *SuiteNotApprovedError", name, err)
	}
	if _, err := NewDecrypter(name, nil, nil); !errors.As(err, &notApproved) {
		t.Fatalf("NewDecrypter(%q) in FIPS mode = %v, want *SuiteNotApprovedError", name, err)
	}
	return true
}

// TestNewDecrypter_HybridOpensThroughTheDevice does the same for the
// post-quantum hybrid, whose two halves are both device-held.
func TestNewDecrypter_HybridOpensThroughTheDevice(t *testing.T) {
	if requireRefusedInFIPSMode(t, KEMMLKEM768X25519) {
		return
	}
	s, err := LookupSuite(KEMMLKEM768X25519)
	if err != nil {
		t.Fatal(err)
	}
	x, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pq, err := mlkem.GenerateKey768()
	if err != nil {
		t.Fatal(err)
	}
	kx, dpq := &deviceKX{key: x}, &devicePQ{key: pq}
	pub, err := hpke.NewHybridPublicKey(pq.Encapsulator(), x.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	payload, err := s.Seal(pub.Bytes(), []byte("info"), []byte("share"))
	if err != nil {
		t.Fatal(err)
	}
	dec, err := NewDecrypter(KEMMLKEM768X25519, kx, dpq)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := s.Open(dec, []byte("info"), payload)
	if err != nil || !bytes.Equal(pt, []byte("share")) {
		t.Fatalf("Open = %q, %v", pt, err)
	}
	if kx.ops == 0 || dpq.ops == 0 {
		t.Fatalf("device operations: agreement %d, decapsulation %d", kx.ops, dpq.ops)
	}
}

// TestNewDecrypter_MLKEMOpensThroughTheDevice does the same for ML-KEM alone:
// the device performs the decapsulation and there is no key agreement.
func TestNewDecrypter_MLKEMOpensThroughTheDevice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params int
	}{{KEMMLKEM768, 768}, {KEMMLKEM1024, 1024}} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := LookupSuite(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			device := newDevicePQ(t, tc.params)
			pub, err := hpke.NewMLKEMPublicKey(device.Encapsulator())
			if err != nil {
				t.Fatal(err)
			}
			payload, err := s.Seal(pub.Bytes(), []byte("info"), []byte("share"))
			if err != nil {
				t.Fatal(err)
			}
			dec, err := NewDecrypter(tc.name, nil, device)
			if err != nil {
				t.Fatal(err)
			}
			pt, err := s.Open(dec, []byte("info"), payload)
			if err != nil || !bytes.Equal(pt, []byte("share")) {
				t.Fatalf("Open = %q, %v", pt, err)
			}
			if device.ops == 0 {
				t.Fatal("the device was never asked to decapsulate: the key was used in process")
			}
		})
	}
}

// TestNewDecrypter_P256HybridOpensThroughTheDevice does the same for the
// hybrids over the NIST curves, which a FIPS deployment uses.
func TestNewDecrypter_P256HybridOpensThroughTheDevice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		curve  ecdh.Curve
		params int
	}{{KEMMLKEM768P256, ecdh.P256(), 768}, {KEMMLKEM1024P384, ecdh.P384(), 1024}} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := LookupSuite(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			key, err := tc.curve.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			kx, pq := &deviceKX{key: key}, newDevicePQ(t, tc.params)
			pub, err := hpke.NewHybridPublicKey(pq.Encapsulator(), key.PublicKey())
			if err != nil {
				t.Fatal(err)
			}
			payload, err := s.Seal(pub.Bytes(), []byte("info"), []byte("share"))
			if err != nil {
				t.Fatal(err)
			}
			dec, err := NewDecrypter(tc.name, kx, pq)
			if err != nil {
				t.Fatal(err)
			}
			pt, err := s.Open(dec, []byte("info"), payload)
			if err != nil || !bytes.Equal(pt, []byte("share")) {
				t.Fatalf("Open = %q, %v", pt, err)
			}
			if kx.ops == 0 || pq.ops == 0 {
				t.Fatalf("device operations: agreement %d, decapsulation %d", kx.ops, pq.ops)
			}
		})
	}
}

// TestNewDecrypter_MLKEMAndHybridRefusals pins that a suite with an ML-KEM
// half takes exactly its own halves: a missing one, a stray one, one of
// another parameter set and one on another curve are each refused.
func TestNewDecrypter_MLKEMAndHybridRefusals(t *testing.T) {
	p256, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p384, err := ecdh.P384().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p521, err := ecdh.P521().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pq768, pq1024 := newDevicePQ(t, 768), newDevicePQ(t, 1024)
	for _, tc := range []struct {
		desc  string
		suite string
		kx    ecdh.KeyExchanger
		pq    crypto.Decapsulator
		isNil bool // ErrNilRecipientKey rather than a mismatch
	}{
		{"ML-KEM without a key", KEMMLKEM768, nil, nil, true},
		{"ML-KEM with a key agreement", KEMMLKEM768, p256, pq768, false},
		{"ML-KEM with only a key agreement", KEMMLKEM768, p256, nil, false},
		{"ML-KEM-768 with an ML-KEM-1024 key", KEMMLKEM768, nil, pq1024, false},
		{"ML-KEM-1024 with an ML-KEM-768 key", KEMMLKEM1024, nil, pq768, false},
		{"hybrid without its key agreement", KEMMLKEM768P256, nil, pq768, true},
		{"hybrid without its ML-KEM half", KEMMLKEM768P256, p256, nil, false},
		{"P-256 hybrid with an ML-KEM-1024 half", KEMMLKEM768P256, p256, pq1024, false},
		{"P-256 hybrid with the halves of the P-384 one", KEMMLKEM768P256, p384, pq1024, false},
		{"P-384 hybrid with the halves of the P-256 one", KEMMLKEM1024P384, p256, pq768, false},
		{"hybrid on a curve of no suite", KEMMLKEM768P256, p521, pq768, false},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			dec, err := NewDecrypter(tc.suite, tc.kx, tc.pq)
			if dec != nil {
				t.Fatal("a decrypter was returned with the refusal")
			}
			var mismatch *KEMKeyMismatchError
			switch {
			case tc.isNil && !errors.Is(err, ErrNilRecipientKey):
				t.Fatalf("err = %v, want ErrNilRecipientKey", err)
			case !tc.isNil && (!errors.As(err, &mismatch) || mismatch.Suite != tc.suite):
				t.Fatalf("err = %v, want KEMKeyMismatchError for %s", err, tc.suite)
			}
		})
	}
}

// TestNewDecrypter_Refusals pins the typed refusals: a missing key, a key of
// another KEM, a stray post-quantum half, an unknown suite, and a hybrid
// without its post-quantum half.
func TestNewDecrypter_Refusals(t *testing.T) {
	p256, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pq, err := mlkem.GenerateKey768()
	if err != nil {
		t.Fatal(err)
	}
	var mismatch *KEMKeyMismatchError
	var unsupported *UnsupportedKEMError
	if _, err := NewDecrypter(KEMP256, nil, nil); !errors.Is(err, ErrNilRecipientKey) {
		t.Fatalf("nil key = %v", err)
	}
	if _, err := NewDecrypter(KEMP384, p256, nil); !errors.As(err, &mismatch) {
		t.Fatalf("a P-256 key under P-384 = %v", err)
	}
	if _, err := NewDecrypter(KEMP256, p256, &devicePQ{key: pq}); !errors.As(err, &mismatch) {
		t.Fatalf("a post-quantum half under a DHKEM = %v", err)
	}
	if _, err := NewDecrypter("nope", p256, nil); !errors.As(err, &unsupported) {
		t.Fatalf("an unknown suite = %v", err)
	}
	// The hybrid's key-shape refusals sit behind its suite refusal, which
	// is what a FIPS deployment meets first.
	if requireRefusedInFIPSMode(t, KEMMLKEM768X25519) {
		return
	}
	x25519, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewDecrypter(KEMMLKEM768X25519, x25519, nil); !errors.As(err, &mismatch) {
		t.Fatalf("a hybrid without its post-quantum half = %v", err)
	}
	if _, err := NewDecrypter(KEMMLKEM768X25519, p256, &devicePQ{key: pq}); !errors.As(err, &mismatch) {
		t.Fatalf("a hybrid over a non-X25519 key = %v", err)
	}
}

// TestRequireRefusedInFIPSMode_AssertsTheRefusal runs the FIPS branch of
// requireRefusedInFIPSMode on an ordinary build, so the assertion the FIPS
// 140-3 job relies on is itself exercised on every run.
func TestRequireRefusedInFIPSMode_AssertsTheRefusal(t *testing.T) {
	withFIPSMode(t, true)
	for _, name := range []string{KEMX25519, KEMMLKEM768X25519} {
		if !requireRefusedInFIPSMode(t, name) {
			t.Fatalf("%s: not treated as refused in FIPS mode", name)
		}
	}
	for _, name := range []string{KEMP256, KEMP384} {
		if requireRefusedInFIPSMode(t, name) {
			t.Fatalf("%s: an approved suite treated as refused in FIPS mode", name)
		}
	}
}

// TestRequireRefusedInFIPSMode_OffOutsideFIPSMode proves the helper leaves
// every suite to its round trip when FIPS mode is off.
func TestRequireRefusedInFIPSMode_OffOutsideFIPSMode(t *testing.T) {
	withFIPSMode(t, false)
	for _, name := range SuiteNames() {
		if requireRefusedInFIPSMode(t, name) {
			t.Fatalf("%s: treated as refused with FIPS mode off", name)
		}
	}
}

// TestPrivateKeyFor_AcceptsADeviceExchanger shows PrivateKeyFor takes any
// ecdh.KeyExchanger, so a device key that also signs opens envelopes sealed
// to its certificate key.
func TestPrivateKeyFor_AcceptsADeviceExchanger(t *testing.T) {
	key, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PrivateKeyFor(KEMP256, &deviceKX{key: key}); err != nil {
		t.Fatalf("a device exchanger = %v", err)
	}
}
