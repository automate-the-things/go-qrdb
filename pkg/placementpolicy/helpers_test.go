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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// testNow is the instant every test certificate is valid at.
var testNow = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

// newKey generates a throwaway ECDSA signing key for one test.
func newKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return k
}

// thumbprint is the SPKI thumbprint a pending first admin records.
func thumbprint(t testing.TB, pub crypto.PublicKey) string {
	t.Helper()
	tp, err := user.PublicKeySPKIThumbprint(pub)
	if err != nil {
		t.Fatalf("PublicKeySPKIThumbprint: %v", err)
	}
	return tp
}

// testCA is a tenant's CA, or the cluster CA.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newCA(t testing.TB, name string) *testCA {
	t.Helper()
	return newCAValid(t, name, testNow.Add(-time.Hour), testNow.Add(time.Hour))
}

// newCAValid is newCA valid from notBefore to notAfter.
func newCAValid(t testing.TB, name string, notBefore, notAfter time.Time) *testCA {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatalf("CreateCertificate(CA): %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate(CA): %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}

// issue returns a client certificate for pub signed by the CA.
func (ca *testCA) issue(t testing.TB, pub crypto.PublicKey) []byte {
	t.Helper()
	return ca.issueValid(t, pub, testNow.Add(-time.Hour), testNow.Add(time.Hour))
}

// issueValid is issue valid from notBefore to notAfter.
func (ca *testCA) issueValid(t testing.TB, pub crypto.PublicKey, notBefore, notAfter time.Time) []byte {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "signer"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatalf("CreateCertificate(signer): %v", err)
	}
	return der
}

// unsigned returns tenant acme's named-set policy for epoch.
func unsigned(epoch uint64, nodes ...string) Policy {
	if len(nodes) == 0 {
		nodes = []string{"node-a", "node-b", "node-c"}
	}
	return Policy{
		Tenant:   "acme",
		Epoch:    epoch,
		IssuedAt: testNow.Unix(),
		Nodes:    nodes,
	}
}

// signed signs p with signer, failing the test on error.
func signed(t testing.TB, signer crypto.Signer, p Policy) Policy {
	t.Helper()
	out, err := Sign(signer, p)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return out
}

// certified signs p with signer under certificate.
func certified(t testing.TB, signer crypto.Signer, certificate []byte, p Policy) Policy {
	t.Helper()
	p.SignerCertificate = certificate
	return signed(t, signer, p)
}

// trust is a tenant's anchors at testNow with every algorithm allowed.
func trust(firstAdmin string, ca, platform *x509.CertPool) Trust {
	return Trust{
		Anchors:    barrierinit.Anchors{FirstAdmin: firstAdmin, CA: ca, Platform: platform, At: testNow},
		Algorithms: DefaultAlgorithms(),
	}
}

// requireReason fails unless err is a *PolicyError for reason.
func requireReason(t testing.TB, err error, reason barrierinit.Reason) {
	t.Helper()
	var pe *PolicyError
	if !errors.As(err, &pe) {
		t.Fatalf("error = %v (%T), want *PolicyError %q", err, err, reason)
	}
	if pe.Reason != reason {
		t.Fatalf("reason = %q, want %q (%v)", pe.Reason, reason, err)
	}
}

// memKV is a faithful in-memory KV: PutIf compares the current value with
// expected the way the state machine's guarded write does, an absent key
// holding the empty value.
type memKV struct {
	mu sync.Mutex
	m  map[string][]byte
}

func newMemKV() *memKV { return &memKV{m: map[string][]byte{}} }

func (k *memKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return bytes.Clone(v), ok, nil
}

func (k *memKV) PutIf(_ context.Context, key string, expected, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !bytes.Equal(k.m[key], expected) {
		return false, nil
	}
	k.m[key] = bytes.Clone(value)
	return true, nil
}

func (k *memKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string][]byte{}
	for key, v := range k.m {
		if strings.HasPrefix(key, prefix) {
			out[key] = bytes.Clone(v)
		}
	}
	return out, nil
}

// snapshot returns a copy of every record, to compare before and after a
// write the book must refuse.
func (k *memKV) snapshot() map[string][]byte {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make(map[string][]byte, len(k.m))
	for key, v := range k.m {
		out[key] = bytes.Clone(v)
	}
	return out
}
