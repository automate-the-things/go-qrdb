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
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

const testBudget = 30 * time.Second

// serve serves the member's two routes over mutual TLS.
func (f *fixture) serve(t *testing.T) string {
	t.Helper()
	s := f.service(t)
	mux := http.NewServeMux()
	mux.HandleFunc(nodeintro.IntroductionPath, s.IntroductionHandler())
	mux.HandleFunc(nodeintro.FormationPath, s.FormationHandler())
	return serveTLS(t, f, mux)
}

func serveTLS(t *testing.T, f *fixture, h http.Handler) string {
	t.Helper()
	return serveTLSOffering(t, f, h, append([]string{"http/1.1"}, nodeintro.Protocols...))
}

// serveTLSOffering is serveTLS with the protocols the server selects from; an
// empty list is a server that selects none.
func serveTLSOffering(t *testing.T, f *fixture, h http.Handler, protos []string) string {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	keydelivery.ServeHTTP1Protocols(srv.Config, nodeintro.Protocols...)
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{f.self},
		ClientCAs:    f.ca.pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		NextProtos:   protos,
	}
	srv.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	// The test certificate names example.com and no address.
	return srv.URL
}

// client dials url under the name the test certificates carry.
func (f *fixture) client(cert tls.Certificate) *nodeintro.Client {
	c := nodeintro.NewClient(cert, f.ca.pool)
	nodeintro.SetServerName(c, "example.com")
	return c
}

// run starts w and returns a function that waits for it to end.
func run(t *testing.T, w *nodeintro.Waiter) (ctx context.Context, stop func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	stop = func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return ctx, stop
}

// awaitTimer blocks until w waits on its clock again.
func awaitTimer(t *testing.T, ctx context.Context, clk *clocktest.Fake) {
	t.Helper()
	if err := clk.BlockUntil(ctx, 1); err != nil {
		t.Fatalf("the waiting node armed no timer: %v", err)
	}
}

func TestIntroduction_RenewsWhileTheNodeWaits(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)

	stg, err := lifecycle.NewLocalStorage(database.BackendMemory, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, stg, nil, lease.NewLessor())
	if err != nil {
		t.Fatalf("NewLocalEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	leases, mvcc := service.NewLeaseService(host, 1), service.NewMVCCKVService(host, 1)
	f.cfg.Advertiser = joinadvertise.New(leases, mvcc, nil,
		featuregate.SupportedNames(), featuregate.AdvertisementPrefix,
		featuregate.ActivatedFeatures, featuregate.RecordedFeatures, featuregate.RecordTold)

	clk := clocktest.New()
	var added atomic.Bool
	w := &nodeintro.Waiter{
		Client: f.client(two), Self: intro(2, addrTwo), Members: []string{f.serve(t)},
		Added: added.Load, Clock: clk, Logger: slog.New(slog.DiscardHandler),
	}
	ctx, stop := run(t, w)
	leaseOf := func() int64 {
		t.Helper()
		kv, err := mvcc.GetRevision(context.Background(), featuregate.AdvertisementPrefix+"2")
		if err != nil {
			t.Fatalf("the advertisement of a waiting node is gone: %v", err)
		}
		return kv.LeaseID
	}

	awaitTimer(t, ctx, clk)
	first := leaseOf()
	if first == 0 {
		t.Fatal("the advertisement has no lease")
	}
	// The node waits far longer than one advertisement lives. Each renewal
	// takes the record to a new lease, so the end of an older one, here its
	// revocation, leaves it.
	if nodeintro.RenewInterval*2 >= joinadvertise.DefaultTTL {
		t.Fatalf("one lost renewal ends the advertisement: renewed every %s, lives %s", nodeintro.RenewInterval, joinadvertise.DefaultTTL)
	}
	for i := range 4 {
		clk.Advance(nodeintro.RenewInterval)
		awaitTimer(t, ctx, clk)
		next := leaseOf()
		if next == first {
			t.Fatalf("renewal %d left the advertisement on its first lease", i+1)
		}
		if err := leases.Revoke(ctx, first); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		if leaseOf() != next {
			t.Fatalf("renewal %d: the record moved off lease %d", i+1, next)
		}
		first = next
	}

	// Added: the node stops at its next turn and writes no more.
	added.Store(true)
	clk.Advance(nodeintro.RenewInterval)
	stop()
	if got := leaseOf(); got != first {
		t.Fatalf("a node that was added renewed its advertisement (lease %d, was %d)", got, first)
	}
}

// TestWaiter_AsksTheNextMemberThenWaits: a member that cannot decide is passed
// over, and with none left the node asks again soon.
func TestWaiter_AsksTheNextMemberThenWaits(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	var busyCalls atomic.Int32
	busy := serveTLS(t, f, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		busyCalls.Add(1)
		http.Error(w, "busy", http.StatusServiceUnavailable)
	}))
	f.members.set(nil, errBroken)
	clk := clocktest.New()
	w := &nodeintro.Waiter{
		Client: f.client(two), Self: intro(2, addrTwo), Members: []string{busy, f.serve(t)},
		Added: func() bool { return false }, Clock: clk,
	}
	ctx, _ := run(t, w)
	awaitTimer(t, ctx, clk)
	if n := f.adverts.len(); n != 0 || busyCalls.Load() != 1 {
		t.Fatalf("%d advertisements after %d questions to the first member, want 0 after 1", n, busyCalls.Load())
	}

	f.members.set(&memberidentity.Membership{Nodes: map[uint64]string{1: addrOne}}, nil)
	clk.Advance(nodeintro.RetryFirst)
	awaitTimer(t, ctx, clk)
	if n := f.adverts.len(); n != 1 || busyCalls.Load() != 2 {
		t.Fatalf("%d advertisements after %d questions to the first member, want 1 after 2", n, busyCalls.Load())
	}
}

// TestWaiter_RefusedNodeWaitsLonger: a refusal is the cluster's decision. The
// node asks no other member and does not hurry back, since every refusal is an
// audit record.
func TestWaiter_RefusedNodeWaitsLonger(t *testing.T) {
	f := newFixture(t)
	stranger := f.ca.issueNode(t, addrThree)
	base := f.serve(t)
	clk := clocktest.New()
	w := &nodeintro.Waiter{
		Client: f.client(stranger), Self: intro(3, addrThree), Members: []string{base, base},
		Added: func() bool { return false }, Clock: clk,
	}
	ctx, _ := run(t, w)
	awaitTimer(t, ctx, clk)
	clk.Advance(nodeintro.RefusedInterval - time.Second)
	if n := f.audit.count(); n != 1 {
		t.Fatalf("%d refusals before the node's next turn, want 1", n)
	}
	clk.Advance(time.Second)
	awaitTimer(t, ctx, clk)
	if n := f.audit.count(); n != 2 {
		t.Fatalf("%d refusals after the node's second turn, want 2", n)
	}
}

func TestWaiter_ReturnsWithNothingToDo(t *testing.T) {
	f := newFixture(t)
	no := func() bool { return false }
	(&nodeintro.Waiter{Client: f.client(f.self), Added: no}).Run(context.Background())
	(&nodeintro.Waiter{Client: f.client(f.self), Members: []string{"https://unused.invalid"}, Added: func() bool { return true }}).Run(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	(&nodeintro.Waiter{Client: f.client(f.self), Members: []string{"https://unused.invalid"}, Added: no}).Run(ctx)
}

func TestClient_Answers(t *testing.T) {
	f := newFixture(t)
	two := f.enrol(t, 2, addrTwo)
	base := f.serve(t)
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	defer cancel()
	c := f.client(two)

	answer, err := c.Formation(ctx, base)
	if err != nil || !answer.InCluster || answer.ReleaseVersion != release.Version() {
		t.Fatalf("Formation = %+v, %v; want a member of this release", answer, err)
	}
	if got, err := c.Introduce(ctx, base, intro(2, addrTwo)); err != nil || got.Member {
		t.Fatalf("Introduce = %+v, %v; want an accepted node that is no member", got, err)
	}
	var refused *nodeintro.StatusError
	if _, err := c.Introduce(ctx, base, intro(2, addrThree)); !errors.As(err, &refused) || refused.Status != http.StatusForbidden || refused.Reason == "" ||
		!strings.Contains(err.Error(), "403") {
		t.Fatalf("Introduce at another address = %v, want a 403 with its reason", err)
	}

	// A server outside the cluster's authority is not believed.
	other := newFixture(t)
	if _, err := c.Formation(ctx, other.serve(t)); err == nil {
		t.Fatal("an answer from a server of another authority was taken")
	}
	if _, err := c.Formation(ctx, "https://bad host"); err == nil {
		t.Fatal("a malformed address was asked")
	}
}

// TestClient_AsksOnlyNodesOfItsCluster: a server certificate of the cluster's
// authority with the right host name is not enough. One that names no node of
// the asker's trust domain gets no request, and an asker whose own certificate
// names no node asks nobody.
func TestClient_AsksOnlyNodesOfItsCluster(t *testing.T) {
	f := newFixture(t)
	node, noNode := f.self, f.ca.issue(t, "")
	otherDomain := f.ca.issue(t, spiffe.NodeURI("other.cluster", addrOne))
	noLeaf := f.ca.issueNode(t, addrTwo)
	noLeaf.Leaf = nil
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	defer cancel()
	for _, tc := range []struct {
		name           string
		asker, server  tls.Certificate
		want           error
		requestsServed int32
	}{
		{"a node", node, node, nil, 2},
		{"an asker with an unparsed certificate", noLeaf, node, nil, 2},
		{"a server that is no node", node, noNode, spiffe.ErrNoNodeSPIFFEID, 0},
		{"a node of another trust domain", node, otherDomain, spiffe.ErrTrustDomainMismatch, 0},
		{"an asker that is no node", noNode, node, spiffe.ErrNoNodeSPIFFEID, 0},
		{"an asker without a certificate", tls.Certificate{}, node, spiffe.ErrNoNodeSPIFFEID, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var served atomic.Int32
			f.self = tc.server
			base := serveTLS(t, f, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				served.Add(1)
				_, _ = io.WriteString(w, `{"in_cluster":true,"member":false}`)
			}))
			c := f.client(tc.asker)
			_, formation := c.Formation(ctx, base)
			_, introduction := c.Introduce(ctx, base, intro(2, addrTwo))
			if !errors.Is(formation, tc.want) || !errors.Is(introduction, tc.want) {
				t.Errorf("Formation = %v, Introduce = %v; want %v", formation, introduction, tc.want)
			}
			if n := served.Load(); n != tc.requestsServed {
				t.Errorf("the server saw %d requests, want %d", n, tc.requestsServed)
			}
		})
	}
}

// TestClient_AsksOverHTTPSOnly: an address with another scheme gets no request,
// whatever would answer there.
func TestClient_AsksOverHTTPSOnly(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	defer cancel()
	var served atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		served.Add(1)
		_, _ = io.WriteString(w, `{"in_cluster":false,"member":false}`)
	}))
	t.Cleanup(plain.Close)
	c := f.client(f.self)
	if answer, err := c.Formation(ctx, plain.URL); err == nil {
		t.Errorf("Formation over http = %+v, want an error", answer)
	}
	if answer, err := c.Introduce(ctx, plain.URL, intro(2, addrTwo)); err == nil {
		t.Errorf("Introduce over http = %+v, want an error", answer)
	}
	if n := served.Load(); n != 0 {
		t.Errorf("the server saw %d requests, want none", n)
	}
}

// TestClient_NegotiatesTheWireVersion: the wire version is settled in the TLS
// handshake. A node that selects none the client offers gets no request, and
// the client says that they share no wire version.
func TestClient_NegotiatesTheWireVersion(t *testing.T) {
	f := newFixture(t)
	for name, tc := range map[string]struct {
		offered []string
		shared  bool
	}{
		"shared":                 {[]string{"h2", "http/1.1", nodeintro.ProtocolV1}, true},
		"no negotiation":         {[]string{}, false},
		"no version in common":   {[]string{"http/1.1", "qrdb-node/0"}, false},
		"ordinary protocol only": {[]string{"http/1.1"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testBudget)
			defer cancel()
			var served atomic.Int32
			base := serveTLSOffering(t, f, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				served.Add(1)
				if r.TLS.NegotiatedProtocol != nodeintro.ProtocolV1 {
					t.Errorf("negotiated %q, want %q", r.TLS.NegotiatedProtocol, nodeintro.ProtocolV1)
				}
				_, _ = io.WriteString(w, `{"in_cluster":true,"member":true}`)
			}), tc.offered)
			c := f.client(f.self)
			_, formation := c.Formation(ctx, base)
			_, introduction := c.Introduce(ctx, base, intro(2, addrTwo))
			for request, err := range map[string]error{"Formation": formation, "Introduce": introduction} {
				var wire *nodeintro.WireVersionError
				if tc.shared && err != nil || !tc.shared && !errors.As(err, &wire) {
					t.Errorf("%s = %v, want shared = %t", request, err, tc.shared)
				}
				if wire != nil && !strings.Contains(wire.Error(), "selected none of them") {
					t.Errorf("%s = %v, want that the node selected none", request, wire)
				}
			}
			if n := served.Load(); tc.shared != (n == 2) || !tc.shared && n != 0 {
				t.Errorf("the node saw %d requests", n)
			}
		})
	}
}

// TestClient_AnswerWithoutADecision: an answer that leaves out what was asked,
// or says it in another type, is an error and no "no".
func TestClient_AnswerWithoutADecision(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	defer cancel()
	for _, body := range []string{
		"{}", "null", `{"release_version":"0.60.0"}`,
		`{"in_cluster":null,"member":null}`, `{"in_cluster":"true","member":1}`,
	} {
		t.Run(body, func(t *testing.T) {
			base := serveTLS(t, f, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, body)
			}))
			c := f.client(f.self)
			if answer, err := c.Formation(ctx, base); err == nil {
				t.Errorf("Formation = %+v, want an error", answer)
			}
			if answer, err := c.Introduce(ctx, base, intro(2, addrTwo)); err == nil {
				t.Errorf("Introduce = %+v, want an error", answer)
			}
		})
	}
}

func TestClient_TypedRefusals(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0"))
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), testBudget)
	defer cancel()
	ask := func(t *testing.T, status int, body string) error {
		t.Helper()
		base := serveTLS(t, f, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/elsewhere")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}))
		_, err := f.client(f.self).Formation(ctx, base)
		if err == nil {
			t.Fatalf("status %d with %q was taken as an answer", status, body)
		}
		return err
	}

	var gap *release.GapError
	if err := ask(t, http.StatusConflict, `{"error":"gap","release_version":"0.50.0"}`); !errors.As(err, &gap) || gap.Local != "0.60.0" || gap.Peer != "0.50.0" {
		t.Errorf("release gap = %v, want both releases", err)
	}
	var wire *nodeintro.WireVersionError
	if err := ask(t, http.StatusUpgradeRequired, `{"error":"x","release_version":"0.61.0","protocols":["qrdb-node/2"]}`); !errors.As(err, &wire) ||
		!strings.Contains(err.Error(), "0.60.0") || !strings.Contains(err.Error(), "0.61.0") || !strings.Contains(err.Error(), "qrdb-node/2") {
		t.Errorf("wire version = %v, want both releases and the versions", err)
	}
	var status *nodeintro.StatusError
	if err := ask(t, http.StatusTemporaryRedirect, ""); !errors.As(err, &status) || status.Status != http.StatusTemporaryRedirect {
		t.Errorf("redirect = %v, want it refused, not followed", err)
	}
	_ = ask(t, http.StatusOK, "not json")
}
