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

package placementpolicy

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/fips140"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// faultKV is a memKV whose reads and guarded writes can fail, and whose
// guarded write can let a rival write land first.
type faultKV struct {
	*memKV
	getErr, putErr error
	// beforePut runs once, inside the first PutIf, before it compares.
	beforePut func(kv *memKV)
}

func (k *faultKV) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if k.getErr != nil {
		return nil, false, k.getErr
	}
	return k.memKV.Get(ctx, key)
}

func (k *faultKV) PutIf(ctx context.Context, key string, expected, value []byte) (bool, error) {
	if k.putErr != nil {
		return false, k.putErr
	}
	if hook := k.beforePut; hook != nil {
		k.beforePut = nil
		hook(k.memKV)
	}
	return k.memKV.PutIf(ctx, key, expected, value)
}

// failingSigner names a usable key but cannot sign, like a device that is
// unplugged mid-request.
type failingSigner struct{ crypto.Signer }

func (failingSigner) Sign(io.Reader, []byte, crypto.SignerOpts) ([]byte, error) {
	return nil, errors.New("device gone")
}

// x25519Key returns a key that encodes as a SubjectPublicKeyInfo but signs with
// no algorithm the signer chain verifies.
func x25519Key(t testing.TB) *ecdh.PublicKey {
	t.Helper()
	k, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("X25519 GenerateKey: %v", err)
	}
	return k.PublicKey()
}

// p256ECDHKey returns a P-256 key-agreement key: FIPS 140-only mode generates
// it, and it encodes as a SubjectPublicKeyInfo, but it is no signing key.
func p256ECDHKey(t testing.TB) *ecdh.PublicKey {
	t.Helper()
	k, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ECDH P-256 GenerateKey: %v", err)
	}
	return k.PublicKey()
}

// namedKey is a public key a test case names.
type namedKey struct {
	name string
	pub  crypto.PublicKey
}

// noAlgorithmKeys returns the public keys of the mode the test runs in that
// encode as a SubjectPublicKeyInfo but sign with no algorithm the signer
// chain verifies: an ECDH P-256 key always, and an X25519 key when FIPS 140
// mode, which refuses X25519, is off.
func noAlgorithmKeys(t testing.TB) []namedKey {
	t.Helper()
	keys := []namedKey{{"ECDH P-256", p256ECDHKey(t)}}
	if !fips140.Enabled() {
		keys = append(keys, namedKey{"X25519", x25519Key(t)})
	}
	return keys
}

// oidSecp256k1 names a curve crypto/x509 does not parse.
var oidSecp256k1 = asn1.ObjectIdentifier{1, 3, 132, 0, 10}

// secp256k1SPKI returns an EC SubjectPublicKeyInfo on secp256k1, a curve no
// algorithm covers and crypto/x509 refuses to parse, in any FIPS 140 mode.
func secp256k1SPKI(t testing.TB) []byte {
	t.Helper()
	curve, err := asn1.Marshal(oidSecp256k1)
	if err != nil {
		t.Fatalf("asn1.Marshal(curve): %v", err)
	}
	point := p256ECDHKey(t).Bytes()
	der, err := asn1.Marshal(struct {
		Algorithm pkix.AlgorithmIdentifier
		PublicKey asn1.BitString
	}{
		Algorithm: pkix.AlgorithmIdentifier{
			Algorithm:  asn1.ObjectIdentifier{1, 2, 840, 10045, 2, 1},
			Parameters: asn1.RawValue{FullBytes: curve},
		},
		PublicKey: asn1.BitString{Bytes: point, BitLength: 8 * len(point)},
	})
	if err != nil {
		t.Fatalf("asn1.Marshal(SubjectPublicKeyInfo): %v", err)
	}
	return der
}

// namedSPKI is an encoded signer key a test case names.
type namedSPKI struct {
	name string
	der  []byte
}

// noAlgorithmSPKIs returns the encoded signer keys of the mode the test runs
// in that do not parse, or parse to a key no algorithm covers: a secp256k1
// key always, and an X25519 key when FIPS 140 mode is off. (An ECDH P-256
// key encodes exactly as an ECDSA P-256 key does, so it is no such key.)
func noAlgorithmSPKIs(t testing.TB) []namedSPKI {
	t.Helper()
	spkis := []namedSPKI{{"secp256k1", secp256k1SPKI(t)}}
	if !fips140.Enabled() {
		spkis = append(spkis, namedSPKI{"X25519", spkiOf(t, x25519Key(t))})
	}
	return spkis
}

func spkiOf(t testing.TB, pub crypto.PublicKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	return der
}

// Each key type the signer chain verifies maps to its algorithm, a policy it
// signs verifies, and any other key type has no algorithm.
func TestAlgorithmFor_EveryVerifiedKeyType(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	for _, tc := range []struct {
		signer crypto.Signer
		want   Algorithm
	}{
		{newKey(t), AlgorithmECDSASHA256},
		{rsaKey, AlgorithmRSAPKCS1v15SHA256},
		{edKey, AlgorithmEd25519},
	} {
		alg, ok := AlgorithmFor(tc.signer.Public())
		if !ok || alg != tc.want {
			t.Fatalf("AlgorithmFor(%T) = %q, %v; want %q", tc.signer.Public(), alg, ok, tc.want)
		}
		p := signed(t, tc.signer, unsigned(1))
		if p.Algorithm != tc.want {
			t.Fatalf("Sign(%T) algorithm = %q, want %q", tc.signer.Public(), p.Algorithm, tc.want)
		}
		if err := Verify(p, trust(thumbprint(t, tc.signer.Public()), nil, nil)); err != nil {
			t.Fatalf("Verify(%s): %v", tc.want, err)
		}
	}
	for _, k := range noAlgorithmKeys(t) {
		if alg, ok := AlgorithmFor(k.pub); ok {
			t.Fatalf("AlgorithmFor(%s) = %q, true; want none", k.name, alg)
		}
	}
}

// Every ill-formed policy is refused as malformed before its signer is
// looked at, whatever field is wrong.
func TestVerify_MalformedRefused(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	good := signed(t, admin, unsigned(1))
	long := strings.Repeat("x", MaxFieldLength+1)
	many := make([]string, MaxEntries+1)
	for i := range many {
		many[i] = fmt.Sprintf("node-%d", i)
	}
	manySelector := make(map[string]string, MaxEntries+1)
	for _, n := range many {
		manySelector[n] = "v"
	}
	for name, mutate := range map[string]func(p *Policy){
		"no tenant":                  func(p *Policy) { p.Tenant = "" },
		"tenant too long":            func(p *Policy) { p.Tenant = long },
		"tenant with slash":          func(p *Policy) { p.Tenant = "acme/other" },
		"epoch zero":                 func(p *Policy) { p.Epoch = 0 },
		"no issue time":              func(p *Policy) { p.IssuedAt = 0 },
		"negative issue time":        func(p *Policy) { p.IssuedAt = -1 },
		"no algorithm":               func(p *Policy) { p.Algorithm = "" },
		"algorithm too long":         func(p *Policy) { p.Algorithm = Algorithm(long) },
		"no signer key":              func(p *Policy) { p.SignerSPKI = nil },
		"signer key too long":        func(p *Policy) { p.SignerSPKI = bytes.Repeat([]byte{1}, MaxFieldLength+1) },
		"certificate too long":       func(p *Policy) { p.SignerCertificate = bytes.Repeat([]byte{1}, MaxFieldLength+1) },
		"no signature":               func(p *Policy) { p.Signature = nil },
		"signature too long":         func(p *Policy) { p.Signature = bytes.Repeat([]byte{1}, MaxFieldLength+1) },
		"neither nodes nor selector": func(p *Policy) { p.Nodes = nil },
		"both nodes and selector":    func(p *Policy) { p.Selector = map[string]string{"zone": "a"} },
		"spread without selector":    func(p *Policy) { p.Spread = []string{"rack"} },
		"duplicate node":             func(p *Policy) { p.Nodes = []string{"node-a", "node-a"} },
		"empty node name":            func(p *Policy) { p.Nodes = []string{"node-a", ""} },
		"too many nodes":             func(p *Policy) { p.Nodes = many },
		"empty selector key": func(p *Policy) {
			p.Nodes, p.Selector = nil, map[string]string{"": "a"}
		},
		"selector value too long": func(p *Policy) {
			p.Nodes, p.Selector = nil, map[string]string{"zone": long}
		},
		"too many selector keys": func(p *Policy) {
			p.Nodes, p.Selector = nil, manySelector
		},
		"duplicate spread key": func(p *Policy) {
			p.Nodes, p.Selector, p.Spread = nil, map[string]string{"zone": "a"}, []string{"rack", "rack"}
		},
		"too many spread keys": func(p *Policy) {
			p.Nodes, p.Selector, p.Spread = nil, map[string]string{"zone": "a"}, many
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := good
			p.Nodes = append([]string(nil), good.Nodes...)
			mutate(&p)
			requireReason(t, Verify(p, tr), barrierinit.ReasonMalformed)
		})
	}
}

// A selector policy with spread keys and attestation signs and verifies, and
// every one of its signed fields is covered: changing one breaks the
// signature.
func TestVerify_SelectorPolicyCoversEveryField(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	p := unsigned(1)
	p.Nodes = nil
	p.Selector = map[string]string{"zone": "eu-1", "tier": "ssd"}
	p.Spread = []string{"rack", "host"}
	p.RequireAttestation = true
	p = signed(t, admin, p)
	if err := Verify(p, tr); err != nil {
		t.Fatalf("Verify(selector policy): %v", err)
	}
	for name, mutate := range map[string]func(p *Policy){
		"selector value":      func(p *Policy) { p.Selector = map[string]string{"zone": "eu-2", "tier": "ssd"} },
		"spread order":        func(p *Policy) { p.Spread = []string{"host", "rack"} },
		"attestation dropped": func(p *Policy) { p.RequireAttestation = false },
		"issue time":          func(p *Policy) { p.IssuedAt-- },
	} {
		t.Run(name, func(t *testing.T) {
			q := p
			mutate(&q)
			requireReason(t, Verify(q, tr), barrierinit.ReasonBadSignature)
		})
	}
}

// A signer key that does not parse, or parses to a key type no algorithm
// covers, is refused as a malformed key.
func TestVerify_MalformedSignerKeyRefused(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	p := signed(t, admin, unsigned(1))

	garbled := p
	garbled.SignerSPKI = []byte("not a key")
	requireReason(t, Verify(garbled, tr), barrierinit.ReasonMalformedKey)

	for _, k := range noAlgorithmSPKIs(t) {
		t.Run(k.name, func(t *testing.T) {
			x := p
			x.SignerSPKI = k.der
			requireReason(t, Verify(x, tr), barrierinit.ReasonMalformedKey)
		})
	}
}

// Sign refuses a missing signer, a key it cannot encode or has no algorithm
// for, an algorithm the key does not sign with, an ill-formed policy, and a
// signer that fails to sign.
func TestSign_Refusals(t *testing.T) {
	admin := newKey(t)

	var unsupported *mtls.UnsupportedSignerError
	if _, err := Sign(nil, unsigned(1)); !errors.As(err, &unsupported) {
		t.Fatalf("Sign(nil) = %v, want *mtls.UnsupportedSignerError", err)
	}

	_, err := ForSigner(unsigned(1), struct{}{})
	requireReason(t, err, barrierinit.ReasonMalformedKey)
	var pe *PolicyError
	if !errors.As(err, &pe) || pe.Err == nil || errors.Unwrap(err) != pe.Err {
		t.Fatalf("ForSigner(unencodable key) = %v, want the encode failure wrapped", err)
	}

	for _, k := range noAlgorithmKeys(t) {
		_, err = ForSigner(unsigned(1), k.pub)
		requireReason(t, err, barrierinit.ReasonMalformedKey)
	}

	wrongAlg := unsigned(1)
	wrongAlg.Algorithm = AlgorithmEd25519
	_, err = Sign(admin, wrongAlg)
	requireReason(t, err, ReasonAlgorithmMismatch)

	_, err = Sign(admin, unsigned(0))
	requireReason(t, err, barrierinit.ReasonMalformed)

	if _, err := Sign(failingSigner{admin}, unsigned(1)); err == nil {
		t.Fatal("Sign with a failing signer succeeded")
	}
}

// ForSigner and Attach complete a policy signed away from this process; a
// detached signature by another key, or over other bytes, is refused.
func TestAttach_DetachedSignature(t *testing.T) {
	admin, other := newKey(t), newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)

	p, err := ForSigner(unsigned(1), admin.Public())
	if err != nil {
		t.Fatalf("ForSigner: %v", err)
	}
	if len(p.Signature) != 0 {
		t.Fatal("ForSigner left a signature")
	}
	sig, err := mtls.SignNonce(admin, p.Message())
	if err != nil {
		t.Fatalf("SignNonce: %v", err)
	}
	attached, err := Attach(p, sig)
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if err := Verify(attached, tr); err != nil {
		t.Fatalf("Verify(attached): %v", err)
	}

	otherSig, err := mtls.SignNonce(other, p.Message())
	if err != nil {
		t.Fatalf("SignNonce(other): %v", err)
	}
	_, err = Attach(p, otherSig)
	requireReason(t, err, barrierinit.ReasonBadSignature)

	garbled := p
	garbled.SignerSPKI = []byte("not a key")
	_, err = Attach(garbled, sig)
	requireReason(t, err, barrierinit.ReasonMalformedKey)

	mismatched := p
	mismatched.Algorithm = AlgorithmEd25519
	_, err = Attach(mismatched, sig)
	requireReason(t, err, ReasonAlgorithmMismatch)

	// A valid signature over an ill-formed policy is still refused.
	bad := p
	bad.Nodes = []string{"node-a", "node-a"}
	badSig, err := mtls.SignNonce(admin, bad.Message())
	if err != nil {
		t.Fatalf("SignNonce(bad): %v", err)
	}
	_, err = Attach(bad, badSig)
	requireReason(t, err, barrierinit.ReasonMalformed)
}

// Parse refuses an empty, oversized or undecodable policy as malformed.
func TestParse_Refusals(t *testing.T) {
	for name, raw := range map[string][]byte{
		"empty":     nil,
		"oversized": bytes.Repeat([]byte(" "), MaxEncodedLength+1),
		"not json":  []byte("{"),
		"bad field": []byte(`{"epoch":"one"}`),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(raw)
			requireReason(t, err, barrierinit.ReasonMalformed)
		})
	}
}

// Every error names what failed and unwraps to its cause.
func TestErrors_TextAndUnwrap(t *testing.T) {
	cause := errors.New("cause")
	for _, tc := range []struct {
		err   error
		parts []string
		cause error
	}{
		{&PolicyError{Tenant: "acme", Epoch: 3, Reason: barrierinit.ReasonWrongSigner, Err: cause},
			[]string{"acme", "epoch 3", string(barrierinit.ReasonWrongSigner), "cause"}, cause},
		{&PolicyError{Tenant: "acme", Epoch: 1, Reason: barrierinit.ReasonMalformed},
			[]string{"acme", "epoch 1", string(barrierinit.ReasonMalformed)}, nil},
		{&PolicyExistsError{Tenant: "acme"}, []string{"acme", "already has"}, nil},
		{&EpochConflictError{Tenant: "acme", Epoch: 5, Current: 3}, []string{"acme", "epoch 3", "epoch 5"}, nil},
		{&CorruptRecordError{Key: Prefix + "acme", Reason: "not the tenant's", Err: cause},
			[]string{Prefix + "acme", "corrupt", "not the tenant's", "cause"}, cause},
		{&CorruptRecordError{Key: Prefix + "acme"}, []string{Prefix + "acme", "corrupt"}, nil},
		{&StoreError{Op: "read policy record", Err: cause}, []string{"read policy record", "cause"}, cause},
	} {
		msg := tc.err.Error()
		for _, part := range tc.parts {
			if !strings.Contains(msg, part) {
				t.Errorf("%T.Error() = %q, missing %q", tc.err, msg, part)
			}
		}
		if got := errors.Unwrap(tc.err); got != tc.cause {
			t.Errorf("errors.Unwrap(%T) = %v, want %v", tc.err, got, tc.cause)
		}
	}
}

// Claim records only a verified epoch-1 policy, succeeds on a retry of the
// stored one, refuses a rival, and reports store and record failures typed.
func TestClaim_Refusals(t *testing.T) {
	ctx := context.Background()
	admin, intruder := newKey(t), newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)

	book := NewBook(newMemKV(), nil)
	var conflict *EpochConflictError
	if err := book.Claim(ctx, signed(t, admin, unsigned(2)), tr); !errors.As(err, &conflict) || conflict.Epoch != 2 {
		t.Fatalf("Claim(epoch 2) = %v, want *EpochConflictError", err)
	}
	requireReason(t, book.Claim(ctx, signed(t, intruder, unsigned(1)), tr), barrierinit.ReasonWrongSigner)
	if _, found, _ := book.Current(ctx, "acme", tr); found {
		t.Fatal("refused Claim stored a policy")
	}

	first := signed(t, admin, unsigned(1))
	if err := book.Claim(ctx, first, tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	retry := unsigned(1)
	retry.IssuedAt--
	if err := book.Claim(ctx, signed(t, admin, retry), tr); err != nil {
		t.Fatalf("Claim retry: %v", err)
	}
	var exists *PolicyExistsError
	if err := book.Claim(ctx, signed(t, admin, unsigned(1, "node-z")), tr); !errors.As(err, &exists) || exists.Tenant != "acme" {
		t.Fatalf("rival Claim = %v, want *PolicyExistsError", err)
	}
	cur, found, err := book.Current(ctx, "acme", tr)
	if err != nil || !found || !bytes.Equal(cur.Message(), first.Message()) {
		t.Fatalf("Current = %+v, %v, %v; want the first claim", cur, found, err)
	}

	down := errors.New("store down")
	var store *StoreError
	if err := NewBook(&faultKV{memKV: newMemKV(), putErr: down}, nil).Claim(ctx, first, tr); !errors.As(err, &store) || !errors.Is(err, down) {
		t.Fatalf("Claim on a failing store = %v, want *StoreError", err)
	}

	corrupt := newMemKV()
	corrupt.m[Prefix+"acme"] = []byte("{")
	var bad *CorruptRecordError
	if err := NewBook(corrupt, nil).Claim(ctx, first, tr); !errors.As(err, &bad) || bad.Err == nil {
		t.Fatalf("Claim over a corrupt record = %v, want *CorruptRecordError", err)
	}
}

// Advance refuses an unverified policy, and reports store failures and a
// record that is not the tenant's policy, typed, leaving the record as is.
func TestAdvance_Refusals(t *testing.T) {
	ctx := context.Background()
	admin, holder, intruder := newKey(t), newKey(t), newKey(t)
	ca := newCA(t, "acme CA")
	cert := ca.issue(t, holder.Public())
	tr := trust(thumbprint(t, admin.Public()), ca.pool, nil)
	first := signed(t, admin, unsigned(1))
	second := certified(t, holder, cert, unsigned(2, "node-b"))
	claimed := func(t *testing.T) *memKV {
		t.Helper()
		kv := newMemKV()
		if err := NewBook(kv, nil).Claim(ctx, first, tr); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		return kv
	}

	t.Run("inactive", func(t *testing.T) {
		inactive := errors.New("not active")
		if err := NewBook(claimed(t), func() error { return inactive }).Advance(ctx, second, tr); !errors.Is(err, inactive) {
			t.Fatalf("Advance = %v, want the activation refusal", err)
		}
	})
	t.Run("uncertified signer", func(t *testing.T) {
		kv := claimed(t)
		requireReason(t, NewBook(kv, nil).Advance(ctx, signed(t, intruder, unsigned(2)), tr), barrierinit.ReasonUntrustedCertificate)
		cur, _, _ := NewBook(kv, nil).Current(ctx, "acme", tr)
		if cur.Epoch != 1 {
			t.Fatalf("refused Advance moved the record to epoch %d", cur.Epoch)
		}
	})
	t.Run("read fails", func(t *testing.T) {
		down := errors.New("store down")
		var store *StoreError
		err := NewBook(&faultKV{memKV: claimed(t), getErr: down}, nil).Advance(ctx, second, tr)
		if !errors.As(err, &store) || !errors.Is(err, down) {
			t.Fatalf("Advance = %v, want *StoreError", err)
		}
	})
	t.Run("write fails", func(t *testing.T) {
		down := errors.New("store down")
		var store *StoreError
		err := NewBook(&faultKV{memKV: claimed(t), putErr: down}, nil).Advance(ctx, second, tr)
		if !errors.As(err, &store) || !errors.Is(err, down) {
			t.Fatalf("Advance = %v, want *StoreError", err)
		}
	})
	t.Run("corrupt record", func(t *testing.T) {
		kv := newMemKV()
		kv.m[Prefix+"acme"] = []byte("not json")
		var bad *CorruptRecordError
		if err := NewBook(kv, nil).Advance(ctx, second, tr); !errors.As(err, &bad) || bad.Err == nil {
			t.Fatalf("Advance = %v, want *CorruptRecordError", err)
		}
	})
	t.Run("another tenant's record", func(t *testing.T) {
		kv := newMemKV()
		other := first
		other.Tenant = "globex"
		raw, err := other.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		kv.m[Prefix+"acme"] = raw
		var bad *CorruptRecordError
		if err := NewBook(kv, nil).Advance(ctx, second, tr); !errors.As(err, &bad) || bad.Reason == "" {
			t.Fatalf("Advance = %v, want *CorruptRecordError", err)
		}
		if _, _, err := NewBook(kv, nil).Current(ctx, "acme", tr); !errors.As(err, &bad) {
			t.Fatalf("Current = %v, want *CorruptRecordError", err)
		}
	})
}

// An Advance whose guarded write loses to a rival landing between its read
// and its write reports the rival's epoch, succeeds when the rival was this
// same policy, and reports a record the rival corrupted.
func TestAdvance_LostRace(t *testing.T) {
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	ca := newCA(t, "acme CA")
	cert := ca.issue(t, holder.Public())
	tr := trust(thumbprint(t, admin.Public()), ca.pool, nil)
	first := signed(t, admin, unsigned(1))
	mine := certified(t, holder, cert, unsigned(2, "node-b"))
	race := func(t *testing.T, rival []byte) error {
		t.Helper()
		kv := newMemKV()
		if err := NewBook(kv, nil).Claim(ctx, first, tr); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		fk := &faultKV{memKV: kv, beforePut: func(m *memKV) { m.m[Prefix+"acme"] = rival }}
		return NewBook(fk, nil).Advance(ctx, mine, tr)
	}
	encode := func(t *testing.T, p Policy) []byte {
		t.Helper()
		raw, err := p.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		return raw
	}

	t.Run("rival epoch wins", func(t *testing.T) {
		rival := encode(t, certified(t, holder, cert, unsigned(2, "node-r")))
		var conflict *EpochConflictError
		if err := race(t, rival); !errors.As(err, &conflict) || conflict.Current != 2 || conflict.Epoch != 2 {
			t.Fatalf("Advance = %v, want *EpochConflictError at 2", err)
		}
	})
	t.Run("same policy signed again", func(t *testing.T) {
		again := unsigned(2, "node-b")
		again.IssuedAt--
		if err := race(t, encode(t, certified(t, holder, cert, again))); err != nil {
			t.Fatalf("Advance = %v, want success", err)
		}
	})
	t.Run("rival corrupts", func(t *testing.T) {
		var bad *CorruptRecordError
		if err := race(t, []byte("{")); !errors.As(err, &bad) {
			t.Fatalf("Advance = %v, want *CorruptRecordError", err)
		}
	})
}
