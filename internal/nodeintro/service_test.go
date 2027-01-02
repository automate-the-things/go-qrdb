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

package nodeintro_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

const (
	trustDomain = "test.cluster"
	addrOne     = "10.0.0.1:63001"
	addrTwo     = "10.0.0.2:63001"
	addrThree   = "10.0.0.3:63001"
)

var errBroken = errors.New("broken")

// authority is a cluster certificate authority.
type authority struct {
	key  *ecdsa.PrivateKey
	cert *x509.Certificate
	pool *x509.CertPool
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return key
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cluster authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &authority{key: key, cert: cert, pool: pool}
}

// issue signs a certificate with one URI SAN, or none for "".
func (a *authority) issue(t *testing.T, uri string) tls.Certificate {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"example.com"},
	}
	if uri != "" {
		u, err := url.Parse(uri)
		if err != nil {
			t.Fatalf("Parse(%s): %v", uri, err)
		}
		tmpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.cert, key.Public(), a.key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	return keyPair(t, der, key)
}

func (a *authority) issueNode(t *testing.T, addr string) tls.Certificate {
	t.Helper()
	return a.issue(t, spiffe.NodeURI(trustDomain, addr))
}

func keyPair(t *testing.T, der []byte, key *ecdsa.PrivateKey) tls.Certificate {
	t.Helper()
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

func identityOf(c tls.Certificate) string { return cluster.MemberIdentityFromCertificate(c.Leaf) }

// committed is a settable committed membership.
type committed struct {
	mu  sync.Mutex
	m   *memberidentity.Membership
	err error
}

func (c *committed) SystemMembers(context.Context) (*memberidentity.Membership, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m, c.err
}

func (c *committed) set(m *memberidentity.Membership, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m, c.err = m, err
}

// recorder is an audit sink that keeps its events, or fails.
type recorder struct {
	audit.AuditLogger
	mu     sync.Mutex
	events []audit.AuditEvent
	err    error
}

func (r *recorder) Emit(_ context.Context, ev audit.AuditEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	r.events = append(r.events, ev)
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

// ledgerSnapshot is every key and value of a store.
func ledgerSnapshot(t *testing.T, store kvstore.AtomicKVStore) map[string]string {
	t.Helper()
	ctx := context.Background()
	keys, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := store.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get(%s): %v", k, err)
		}
		out[k] = string(v)
	}
	return out
}

// adverts is the plain KV an advertisement is written to.
type adverts struct {
	mu   sync.Mutex
	recs map[string][]byte
	err  error
}

func (a *adverts) Put(_ context.Context, key string, value []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return a.err
	}
	if a.recs == nil {
		a.recs = make(map[string][]byte)
	}
	a.recs[key] = value
	return nil
}

func (a *adverts) len() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.recs)
}

// fixture is member 1 of a cluster and everything its service decides by.
type fixture struct {
	ca      *authority
	self    tls.Certificate
	members *committed
	ledger  kvstore.AtomicKVStore
	audit   *recorder
	adverts *adverts
	cfg     nodeintro.Config
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		ca:      newAuthority(t),
		members: &committed{},
		ledger:  kvstore.NewMemoryKVStore(),
		audit:   &recorder{},
		adverts: &adverts{},
	}
	f.self = f.ca.issueNode(t, addrOne)
	f.members.set(&memberidentity.Membership{
		Nodes:      map[uint64]string{1: addrOne},
		Identities: map[uint64]string{1: identityOf(f.self)},
	}, nil)
	f.cfg = nodeintro.Config{
		ReplicaID:   1,
		TrustDomain: trustDomain,
		CACertPool:  f.ca.pool,
		Members:     f.members,
		Ledger:      clusterenroll.NewMemberLedger(f.ledger, trustDomain),
		Advertiser: joinadvertise.New(nil, nil, f.adverts,
			featuregate.SupportedNames(), featuregate.AdvertisementPrefix,
			featuregate.ActivatedFeatures, featuregate.RecordedFeatures, featuregate.RecordTold),
		Audit: f.audit,
	}
	return f
}

// enrol admits the node at addr through the cluster's own enrolment, which is
// what records its identity in the join ledger, and returns its certificate.
func (f *fixture) enrol(t *testing.T, replicaID uint64, addr string) tls.Certificate {
	t.Helper()
	t.Cleanup(clusterenroll.ResetJoinAttemptGuardForTest())
	ctx := context.Background()
	provider, err := cakey.NewStaticProvider(f.ca.key, f.ca.cert)
	if err != nil {
		t.Fatalf("NewStaticProvider: %v", err)
	}
	token, _, err := clusterenroll.MintJoinToken(ctx, f.ledger, trustDomain, addr, time.Hour)
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	uri, err := url.Parse(spiffe.NodeURI(trustDomain, addr))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	key := newKey(t)
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{URIs: []*url.URL{uri}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	resp := clusterenroll.HandleJoinRequest(ctx, provider, f.ledger, trustDomain, &clusterenroll.JoinRequest{
		Token: token, CSRDER: csr, NodeURI: uri.String(), ReplicaID: replicaID, ReleaseVersion: release.Version(),
	}, nil)
	if resp.Error != "" {
		t.Fatalf("HandleJoinRequest: %s", resp.Error)
	}
	block, _ := pem.Decode(resp.CertPEM)
	if block == nil {
		t.Fatal("the enrolment reply holds no certificate")
	}
	return keyPair(t, block.Bytes, key)
}

func (f *fixture) service(t *testing.T) *nodeintro.Service {
	t.Helper()
	s, err := nodeintro.NewService(f.cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return s
}

func intro(replicaID uint64, addr string) nodeintro.Introduction {
	return nodeintro.Introduction{
		ReplicaID: replicaID, Address: addr, Features: featuregate.SupportedNames(), ReleaseVersion: release.Version(),
	}
}

// call sends one request on a connection that presented cert (nil for none) and
// negotiated wire (empty for no protocol).
func call(h http.HandlerFunc, method string, cert *tls.Certificate, wire string, body []byte) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/", bytes.NewReader(body))
	r.TLS = &tls.ConnectionState{NegotiatedProtocol: wire}
	if cert != nil {
		r.TLS.PeerCertificates = []*x509.Certificate{cert.Leaf}
	}
	w := httptest.NewRecorder()
	h(w, r)
	return w
}

func introduce(t *testing.T, s *nodeintro.Service, cert *tls.Certificate, in nodeintro.Introduction) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return call(s.IntroductionHandler(), http.MethodPost, cert, nodeintro.ProtocolV1, body)
}

func question(s *nodeintro.Service, cert *tls.Certificate) *httptest.ResponseRecorder {
	return call(s.FormationHandler(), http.MethodGet, cert, nodeintro.ProtocolV1, nil)
}

func wantStatus(t *testing.T, w *httptest.ResponseRecorder, want int) {
	t.Helper()
	if w.Code != want {
		t.Fatalf("status = %d (%s), want %d", w.Code, strings.TrimSpace(w.Body.String()), want)
	}
}

func TestIntroduction_AdvertisesOnlyALedgerIdentity(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	stranger := f.ca.issueNode(t, addrThree)
	impostor := f.ca.issueNode(t, addrTwo)
	s := f.service(t)
	before := ledgerSnapshot(t, f.ledger)

	// A certificate of the cluster's authority is not an admission, whether
	// or not it names the address that was admitted.
	wantStatus(t, introduce(t, s, &stranger, intro(3, addrThree)), http.StatusForbidden)
	wantStatus(t, introduce(t, s, &impostor, intro(2, addrTwo)), http.StatusForbidden)
	if n := f.adverts.len(); n != 0 {
		t.Fatalf("%d advertisements were written for identities the ledger does not hold", n)
	}

	w := introduce(t, s, &two, intro(2, addrTwo))
	wantStatus(t, w, http.StatusOK)
	if got := strings.TrimSpace(w.Body.String()); got != `{"member":false}` {
		t.Fatalf("answer = %s, want that the node is no member and nothing else", got)
	}
	var rec cluster.Member
	if err := json.Unmarshal(f.adverts.recs[featuregate.AdvertisementPrefix+"2"], &rec); err != nil {
		t.Fatalf("advertisement of replica 2: %v", err)
	}
	if rec.NodeID != 2 || rec.Address != addrTwo || rec.ReleaseVersion != release.Version() || len(rec.Features) != len(featuregate.SupportedNames()) {
		t.Fatalf("advertisement = %+v, want what the node said of itself", rec)
	}
	if n := f.adverts.len(); n != 1 {
		t.Fatalf("%d advertisements written, want one", n)
	}
	if after := ledgerSnapshot(t, f.ledger); !maps.Equal(before, after) {
		t.Fatalf("an introduction changed the join ledger:\n%v\nwas\n%v", after, before)
	}
}

func TestIntroduction_OtherIdentityRefusedAndAudited(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	three := f.enrol(t, 3, addrThree)
	impostor := f.ca.issueNode(t, addrTwo)
	stranger := f.ca.issueNode(t, "10.0.0.9:63001")
	s := f.service(t)

	for i, tc := range []struct {
		name string
		cert tls.Certificate
		in   nodeintro.Introduction
		why  string
	}{
		{"another key for a recorded address", impostor, intro(2, addrTwo), "another identity for the address"},
		{"an admitted node at another node's address", three, intro(2, addrTwo), "another identity for the address"},
		{"an admitted node with another node's number", two, intro(3, addrTwo), "recorded for another node"},
		{"an admitted node with a number nobody holds", two, intro(7, addrTwo), "does not hold the replica number"},
		{"an address the ledger does not hold", stranger, intro(9, "10.0.0.9:63001"), "no identity for the address"},
		{"the number of a member", two, intro(1, addrTwo), "belongs to a member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := introduce(t, s, &tc.cert, tc.in)
			wantStatus(t, w, http.StatusForbidden)
			if strings.Contains(w.Body.String(), "spki") || strings.Contains(w.Body.String(), identityOf(two)) {
				t.Fatalf("the refusal names an identity: %s", w.Body.String())
			}
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("a refused introduction wrote %d advertisements", n)
			}
			if n := f.audit.count(); n != i+1 {
				t.Fatalf("%d audit records, want %d", n, i+1)
			}
			ev := f.audit.events[i]
			node, err := spiffe.NodeFromCert(tc.cert.Leaf, trustDomain)
			if err != nil {
				t.Fatalf("NodeFromCert: %v", err)
			}
			if ev.Actor != node.String() || ev.Action != "cluster_introduction" ||
				ev.Resource != "cluster:member:"+strconv.FormatUint(tc.in.ReplicaID, 10) ||
				!strings.HasPrefix(ev.Outcome, audit.OutcomeDenied+":") || !strings.Contains(ev.Outcome, tc.why) ||
				ev.Attributes["address"] != tc.in.Address || ev.ClientIP != "192.0.2.1" {
				t.Fatalf("audit record = %+v, want the refusal of %s with %q", ev, node, tc.why)
			}
		})
	}

	t.Run("a refusal that cannot be recorded", func(t *testing.T) {
		f.audit.err = errBroken
		t.Cleanup(func() { f.audit.err = nil })
		wantStatus(t, introduce(t, s, &impostor, intro(2, addrTwo)), http.StatusServiceUnavailable)
		if n := f.adverts.len(); n != 0 {
			t.Fatalf("%d advertisements written", n)
		}
	})
}

// TestIntroduction_RefusalWithoutAnAuditLog: a node without an audit log does
// not pass off an unrecorded refusal as a recorded one.
func TestIntroduction_RefusalWithoutAnAuditLog(t *testing.T) {
	for policy, want := range map[audit.FailurePolicy]int{
		audit.FailClosed: http.StatusServiceUnavailable,
		audit.FailOpen:   http.StatusForbidden,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			f := newFixture(t)
			f.cfg.Audit, f.cfg.AuditPolicy = nil, policy
			stranger := f.ca.issueNode(t, addrThree)
			wantStatus(t, introduce(t, f.service(t), &stranger, intro(3, addrThree)), want)
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("%d advertisements written", n)
			}
		})
	}
}

// TestIntroduction_MemberIsNotAdvertised: a member publishes its own
// advertisement, which an introduction must not replace.
func TestIntroduction_MemberIsNotAdvertised(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	s := f.service(t)
	for name, m := range map[string]*memberidentity.Membership{
		"voter":    {Nodes: map[uint64]string{1: addrOne, 2: addrTwo}},
		"observer": {Nodes: map[uint64]string{1: addrOne}, Observers: map[uint64]string{2: addrTwo}},
		"witness":  {Nodes: map[uint64]string{1: addrOne}, Witnesses: map[uint64]string{2: addrTwo}},
	} {
		t.Run(name, func(t *testing.T) {
			m.Identities = map[uint64]string{1: identityOf(f.self), 2: identityOf(two)}
			f.members.set(m, nil)
			w := introduce(t, s, &two, intro(2, addrTwo))
			wantStatus(t, w, http.StatusOK)
			if got := strings.TrimSpace(w.Body.String()); got != `{"member":true}` {
				t.Fatalf("answer = %s, want that the node is a member", got)
			}
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("%d advertisements written for a member", n)
			}
		})
	}
}

// brokenLedger cannot be read.
type brokenLedger struct{}

func (brokenLedger) AdmittedIdentity(context.Context, uint64, uint64, string, string, *memberidentity.Membership) (string, error) {
	return "", errBroken
}

func TestIntroduction_UndecidedWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(*fixture)
	}{
		{"the membership cannot be read", func(f *fixture) { f.members.set(nil, errBroken) }},
		{"there is no membership", func(f *fixture) { f.members.set(nil, nil) }},
		{"the membership does not name the asked node", func(f *fixture) {
			f.members.set(&memberidentity.Membership{Nodes: map[uint64]string{5: "10.0.0.5:63001"}}, nil)
		}},
		{"the ledger cannot be read", func(f *fixture) { f.cfg.Ledger = brokenLedger{} }},
		{"the advertisement cannot be written", func(f *fixture) { f.adverts.err = errBroken }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			two := f.enrol(t, 2, addrTwo)
			tc.breakIt(f)
			w := introduce(t, f.service(t), &two, intro(2, addrTwo))
			wantStatus(t, w, http.StatusServiceUnavailable)
			if strings.Contains(w.Body.String(), errBroken.Error()) {
				t.Fatalf("the answer carries the internal error: %s", w.Body.String())
			}
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("%d advertisements written", n)
			}
			if n := f.audit.count(); n != 0 {
				t.Fatalf("%d audit records for an introduction nobody decided on", n)
			}
		})
	}
}

func TestIntroduction_MalformedRefused(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	s := f.service(t)
	for name, body := range map[string]string{
		"not JSON":   "{",
		"no number":  `{"address":"` + addrTwo + `"}`,
		"no address": `{"replica_id":2}`,
		"too large":  `{"address":"` + strings.Repeat("a", 65<<10) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			wantStatus(t, call(s.IntroductionHandler(), http.MethodPost, &two, nodeintro.ProtocolV1, []byte(body)), http.StatusBadRequest)
		})
	}
	if n := f.adverts.len(); n != 0 {
		t.Fatalf("%d advertisements written", n)
	}
}

func TestIntroduction_ReleaseGapRefused(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0"))
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	in := intro(2, addrTwo)
	in.ReleaseVersion = "0.50.0"
	w := introduce(t, f.service(t), &two, in)
	wantStatus(t, w, http.StatusConflict)
	if !strings.Contains(w.Body.String(), `"release_version":"0.60.0"`) || f.adverts.len() != 0 {
		t.Fatalf("answer = %s with %d advertisements, want this node's release and none", w.Body.String(), f.adverts.len())
	}
}

// TestIntroduction_IdentityBeforeRelease: a caller whose identity the cluster
// does not hold is refused for that and audited, whatever its release. A node
// the cluster knows hears of the gap.
func TestIntroduction_IdentityBeforeRelease(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0"))
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	impostor := f.ca.issueNode(t, addrTwo)
	stranger := f.ca.issueNode(t, addrThree)
	s := f.service(t)
	for _, tc := range []struct {
		name          string
		cert          tls.Certificate
		in            nodeintro.Introduction
		want, records int
	}{
		{"an address the ledger does not hold", stranger, intro(3, addrThree), http.StatusForbidden, 1},
		{"another key for a recorded address", impostor, intro(2, addrTwo), http.StatusForbidden, 1},
		{"the number of a member", two, intro(1, addrOne), http.StatusForbidden, 1},
		{"an admitted node", two, intro(2, addrTwo), http.StatusConflict, 0},
		{"a member", f.self, intro(1, addrOne), http.StatusConflict, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := f.audit.count()
			tc.in.ReleaseVersion = "0.50.0"
			w := introduce(t, s, &tc.cert, tc.in)
			wantStatus(t, w, tc.want)
			if named := strings.Contains(w.Body.String(), "0.60.0"); named != (tc.want == http.StatusConflict) {
				t.Fatalf("answer = %s, want this member's release only for a node the cluster knows", w.Body.String())
			}
			if n := f.audit.count() - before; n != tc.records {
				t.Fatalf("%d audit records, want %d", n, tc.records)
			}
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("%d advertisements written", n)
			}
		})
	}
}

// revocation answers every revocation check alike.
type revocation struct {
	revoked bool
	err     error
}

func (r revocation) IsCertRevoked(context.Context, *x509.Certificate) (bool, error) {
	return r.revoked, r.err
}

var _ auth.RevocationChecker = revocation{}

// sealedRevocationsError is the error of a revocation store behind a sealed barrier.
type sealedRevocationsError struct{}

func (sealedRevocationsError) Error() string                    { return "the revocation store is sealed" }
func (sealedRevocationsError) RevocationStateUnavailable() bool { return true }

// TestNodeRequests_OnlyClusterNodes: both requests refuse, before their body
// is read, every caller that is not a node of the cluster's authority or
// shares no wire version.
func TestNodeRequests_OnlyClusterNodes(t *testing.T) {
	f := newFixture(t)
	node := f.enrol(t, 2, addrTwo)
	foreign := newAuthority(t).issueNode(t, addrTwo)
	noNode := f.ca.issue(t, "")
	otherDomain := f.ca.issue(t, spiffe.NodeURI("other.cluster", addrTwo))

	for _, tc := range []struct {
		name   string
		cert   *tls.Certificate
		wire   string
		config func(*nodeintro.Config)
		want   int
	}{
		{name: "no certificate", wire: nodeintro.ProtocolV1, want: http.StatusUnauthorized},
		{name: "another authority", cert: &foreign, wire: nodeintro.ProtocolV1, want: http.StatusUnauthorized},
		{name: "no authority configured", cert: &node, wire: nodeintro.ProtocolV1, config: func(c *nodeintro.Config) { c.CACertPool = nil }, want: http.StatusUnauthorized},
		{name: "a certificate that names no node", cert: &noNode, wire: nodeintro.ProtocolV1, want: http.StatusUnauthorized},
		{name: "another trust domain", cert: &otherDomain, wire: nodeintro.ProtocolV1, want: http.StatusForbidden},
		{name: "revoked", cert: &node, wire: nodeintro.ProtocolV1, config: func(c *nodeintro.Config) { c.Revocation = revocation{revoked: true} }, want: http.StatusUnauthorized},
		{name: "revocation unknown", cert: &node, wire: nodeintro.ProtocolV1, config: func(c *nodeintro.Config) { c.Revocation = revocation{err: errBroken} }, want: http.StatusServiceUnavailable},
		{name: "revocations sealed", cert: &node, wire: nodeintro.ProtocolV1, config: func(c *nodeintro.Config) { c.Revocation = revocation{err: sealedRevocationsError{}} }, want: http.StatusServiceUnavailable},
		{name: "no wire version", cert: &node, want: http.StatusUpgradeRequired},
		{name: "another wire version", cert: &node, wire: "http/1.1", want: http.StatusUpgradeRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := f.cfg
			if tc.config != nil {
				tc.config(&cfg)
			}
			s, err := nodeintro.NewService(cfg)
			if err != nil {
				t.Fatalf("NewService: %v", err)
			}
			body, err := json.Marshal(intro(2, addrTwo))
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			wantStatus(t, call(s.IntroductionHandler(), http.MethodPost, tc.cert, tc.wire, body), tc.want)
			w := call(s.FormationHandler(), http.MethodGet, tc.cert, tc.wire, nil)
			wantStatus(t, w, tc.want)
			if tc.want != http.StatusUpgradeRequired && strings.Contains(w.Body.String(), "release_version") {
				t.Fatalf("a caller that is no accepted node hears the release: %s", w.Body.String())
			}
			if strings.Contains(w.Body.String(), "in_cluster") {
				t.Fatalf("a refused caller got an answer: %s", w.Body.String())
			}
			if n := f.adverts.len(); n != 0 {
				t.Fatalf("%d advertisements written", n)
			}
		})
	}

	s := f.service(t)
	wantStatus(t, call(s.IntroductionHandler(), http.MethodGet, &node, nodeintro.ProtocolV1, nil), http.StatusMethodNotAllowed)
	wantStatus(t, call(s.FormationHandler(), http.MethodPost, &node, nodeintro.ProtocolV1, nil), http.StatusMethodNotAllowed)
}

func TestQuestion_AnswersWhetherInACluster(t *testing.T) {
	f := newFixture(t)
	asker := f.ca.issueNode(t, addrThree)
	s := f.service(t)
	answer := func(t *testing.T) bool {
		t.Helper()
		w := question(s, &asker)
		wantStatus(t, w, http.StatusOK)
		var a nodeintro.FormationAnswer
		if err := json.Unmarshal(w.Body.Bytes(), &a); err != nil {
			t.Fatalf("answer %s: %v", w.Body.String(), err)
		}
		if a.ReleaseVersion != release.Version() {
			t.Fatalf("release = %q, want %q", a.ReleaseVersion, release.Version())
		}
		return a.InCluster
	}
	member := &memberidentity.Membership{Nodes: map[uint64]string{1: addrOne}}

	// A node that has not learned what it is does not say "no".
	f.members.set(nil, errBroken)
	wantStatus(t, question(s, &asker), http.StatusServiceUnavailable)

	f.members.set(member, nil)
	if !answer(t) {
		t.Fatal("a member says it is in no cluster")
	}
	// A member without a leader is still in a cluster.
	f.members.set(nil, errBroken)
	if !answer(t) {
		t.Fatal("a member that lost its leader says it is in no cluster")
	}
	// The committed membership no longer names the node.
	f.members.set(&memberidentity.Membership{Nodes: map[uint64]string{2: addrTwo}}, nil)
	if answer(t) {
		t.Fatal("a node its cluster does not name says it is in one")
	}
	f.members.set(nil, errBroken)
	wantStatus(t, question(s, &asker), http.StatusServiceUnavailable)
}

func TestQuestion_AdmitsNobody(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	stranger := f.ca.issueNode(t, addrThree)
	s := f.service(t)
	before := ledgerSnapshot(t, f.ledger)

	for _, asker := range []*tls.Certificate{&two, &stranger} {
		w := question(s, asker)
		wantStatus(t, w, http.StatusOK)
		var fields map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &fields); err != nil {
			t.Fatalf("answer %s: %v", w.Body.String(), err)
		}
		// The answer holds two facts and nothing a node could accept a
		// member by.
		delete(fields, "in_cluster")
		delete(fields, "release_version")
		if len(fields) != 0 {
			t.Fatalf("the answer also holds %v", fields)
		}
	}
	if after := ledgerSnapshot(t, f.ledger); !maps.Equal(before, after) {
		t.Fatalf("the question changed the join ledger:\n%v\nwas\n%v", after, before)
	}
	if n := f.adverts.len(); n != 0 {
		t.Fatalf("the question wrote %d advertisements", n)
	}
	// Having asked is no admission: the stranger is refused as before.
	wantStatus(t, introduce(t, s, &stranger, intro(3, addrThree)), http.StatusForbidden)
}

func TestNewService_RequiresWhatItDecidesBy(t *testing.T) {
	f := newFixture(t)
	for name, drop := range map[string]func(*nodeintro.Config){
		"replica number": func(c *nodeintro.Config) { c.ReplicaID = 0 },
		"members":        func(c *nodeintro.Config) { c.Members = nil },
		"ledger":         func(c *nodeintro.Config) { c.Ledger = nil },
		"advertiser":     func(c *nodeintro.Config) { c.Advertiser = nil },
	} {
		cfg := f.cfg
		drop(&cfg)
		if _, err := nodeintro.NewService(cfg); !errors.Is(err, nodeintro.ErrIncompleteConfig) {
			t.Errorf("NewService without the %s = %v, want ErrIncompleteConfig", name, err)
		}
	}
	// Without a trust domain every node certificate would match.
	for domain, want := range map[string]error{"": spiffe.ErrTrustDomainEmpty, "Not A Domain": spiffe.ErrTrustDomainInvalid} {
		cfg := f.cfg
		cfg.TrustDomain = domain
		if _, err := nodeintro.NewService(cfg); !errors.Is(err, want) {
			t.Errorf("NewService in the trust domain %q = %v, want %v", domain, err, want)
		}
	}
}
