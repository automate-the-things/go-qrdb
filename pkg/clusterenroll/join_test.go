// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// White-box tests for the fetch path: fetching a CA bundle from a live
// advertiser and the truststrap method wiring.

package clusterenroll

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-truststrap/pkg/spkipin"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterca"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// freePort returns a TCP port with nothing bound to it.
//
// The advertiser treats NoisePort 0 as "use DefaultNoisePort" rather than
// "let the OS choose", so every advertiser started with the zero value lands
// on the same fixed port. Tests that each start one must therefore pick
// distinct ports explicitly, or a test will silently enroll against another
// test's advertiser -- which is how this file first failed, fetching an
// anchor-only bundle from a neighbouring test and reporting a missing CA key.
//
// The port comes from netport.Reserve: a "127.0.0.1:0" probe closed before
// the advertiser binds hands out an ephemeral-range number any outbound
// socket -- or another test process -- can take in between.
func freePort(t *testing.T) int {
	t.Helper()
	ports, err := netport.Reserve("127.0.0.1", 1)
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	return ports[0]
}

// testBindHost is the bind host every advertiser in this package's tests
// uses. AdvertiseOptions.NoiseHost has no default -- StartAdvertiser fails
// closed without one (go-qrdb#167) -- and loopback keeps the suite from
// opening a wildcard socket on the build host.
const testBindHost = "127.0.0.1"

// startFirstNode brings up a real first node (path 5): it generates the
// cluster CA and starts the Noise advertiser on a port of its own. The
// returned options are what a joining node needs to reach it.
func startFirstNode(t *testing.T) (*Advertiser, BootstrapOptions) {
	t.Helper()

	port := freePort(t)
	opts := &Options{
		RaftAddress: "127.0.0.1:63001",
		TrustDomain: "test.cluster",
		DataDir:     t.TempDir(),
		SingleNode:  false,
		Advertise:   AdvertiseOptions{NoisePort: port, NoiseHost: testBindHost},
	}

	_, adv, err := Resolve(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("first node Resolve: %v", err)
	}
	if adv == nil {
		t.Fatal("first node must return an advertiser")
	}
	t.Cleanup(adv.Stop)

	// Both suites' keys are pinned, as an operator configures a mixed fleet:
	// a runtime that may use Noise negotiates it, and a FIPS 140-3 runtime --
	// whose advertiser holds no Noise key, so NoiseKey is empty -- uses P-256.
	return adv, BootstrapOptions{
		NoiseKey: hex.EncodeToString(adv.NoisePublicKey()),
		P256Key:  hex.EncodeToString(adv.P256PublicKey()),
		// Addr() now reports the host the advertiser was actually bound
		// to, so the joining node dials exactly that.
		NoiseAddr: adv.Addr(),
	}
}

// TestFetchAnchorReportsAFetchFailure covers the path where no bootstrap
// method can reach a bundle. It must fail loudly: a node that silently
// continued would fall back to a self-signed identity the cluster does not
// trust.
func TestFetchAnchorReportsAFetchFailure(t *testing.T) {
	opts := &Options{
		RaftAddress: "127.0.0.1:63003",
		TrustDomain: "test.cluster",
		DataDir:     t.TempDir(),
		Bootstrap: BootstrapOptions{
			// A syntactically valid but unreachable endpoint.
			DirectURL: "https://127.0.0.1:1/bundle",
		},
	}

	_, err := FetchAnchor(context.Background(), opts, discardLogger())
	if err == nil {
		t.Fatal("FetchAnchor must fail when no bundle can be fetched")
	}
	var want *FetchError
	if !errors.As(err, &want) {
		t.Fatalf("error = %v (%T), want *FetchError", err, err)
	}
}

// TestAutoFetchBundleWiresEveryConfiguredMethod covers the per-method config
// branches. Each fetch is expected to FAIL (nothing is listening) -- what is
// under test is that the option shape produces a configured method at all
// rather than being silently dropped, which would make an operator's
// --bootstrap-spki flag a no-op that reports no error.
func TestAutoFetchBundleWiresEveryConfiguredMethod(t *testing.T) {
	tests := []struct {
		name      string
		bootstrap BootstrapOptions
	}{
		{
			name:      "spki",
			bootstrap: BootstrapOptions{SPKIPin: "aGVsbG8=", ServerAddr: "127.0.0.1:1"},
		},
		{
			name:      "dane",
			bootstrap: BootstrapOptions{DANEDNS: "127.0.0.1:1", ServerAddr: "127.0.0.1:1"},
		},
		{
			name:      "direct",
			bootstrap: BootstrapOptions{DirectURL: "https://127.0.0.1:1/bundle"},
		},
		{
			name: "several at once",
			bootstrap: BootstrapOptions{
				SPKIPin:    "aGVsbG8=",
				ServerAddr: "127.0.0.1:1",
				DirectURL:  "https://127.0.0.1:1/bundle",
				DANEDNS:    "127.0.0.1:1",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := &Options{
				RaftAddress: "127.0.0.1:63004",
				TrustDomain: "test.cluster",
				DataDir:     t.TempDir(),
				Bootstrap:   tc.bootstrap,
			}
			_, err := autoFetchBundle(context.Background(), opts, discardLogger())
			if err == nil {
				t.Fatal("expected the fetch to fail against a dead endpoint")
			}
			var want *FetchError
			if !errors.As(err, &want) {
				t.Fatalf("error = %v (%T), want *FetchError", err, err)
			}
		})
	}
}

// TestLogAdvertiserInfoToleratesAbsentAdvertisers covers the nil guards. This
// runs on the startup path, so a panic here would take down a node that had
// otherwise enrolled successfully.
func TestLogAdvertiserInfoToleratesAbsentAdvertisers(t *testing.T) {
	logAdvertiserInfo(nil, AdvertiseOptions{})
	logAdvertiserInfo(&Advertiser{}, AdvertiseOptions{})
}

// TestLogAdvertiserInfoDefaultsTheAdminPort covers the zero-port branch, where
// the logged value is the port the server will actually use rather than the
// literal zero the operator did not set.
func TestLogAdvertiserInfoDefaultsTheAdminPort(t *testing.T) {
	adv, _ := startFirstNode(t)

	logAdvertiserInfo(adv, AdvertiseOptions{AdminPort: 0})
	logAdvertiserInfo(adv, AdvertiseOptions{AdminPort: 9443})
}

// clusterMember is one admitted node in TestJoin_SurvivesFirstNodeLoss's
// simulated cluster: an anchor advertiser (for FetchAnchor) plus a join
// listener (for member-side CSR signing), both backed by the SAME Key A
// cakey.Provider every admitted member shares once Key A is replicated.
type clusterMember struct {
	adv *Advertiser
	js  *JoinServer
}

func (m *clusterMember) stop() {
	m.adv.Stop()
	m.js.Stop()
}

// bootstrap pins both suites on both listeners, so the joiner negotiates Noise
// where this runtime may use it and P-256 under FIPS 140-3 mode, where the
// member holds no Noise key and the Noise fields are empty.
func (m *clusterMember) bootstrap(token string) BootstrapOptions {
	return BootstrapOptions{
		NoiseKey:    hex.EncodeToString(m.adv.NoisePublicKey()),
		P256Key:     hex.EncodeToString(m.adv.P256PublicKey()),
		NoiseAddr:   m.adv.Addr(),
		JoinAddr:    m.js.Addr(),
		JoinKey:     hex.EncodeToString(m.js.PublicKey()),
		JoinP256Key: hex.EncodeToString(m.js.P256PublicKey()),
		JoinToken:   token,
	}
}

// startClusterMember starts one admitted member's enrollment surface over
// the shared cluster CA provider and the shared join-token store (the SAME
// replicated store a real cluster's members read Key A and join tokens
// through). caCertPEM is the anchor it advertises -- every member
// advertises the SAME certificate, exactly as every member of a real
// cluster does.
func startClusterMember(t *testing.T, provider cakey.Provider, caCertPEM []byte, store kvstore.AtomicKVStore) *clusterMember {
	t.Helper()

	anchorPort := freePort(t)
	adv, err := StartAnchorAdvertiser(caCertPEM, AdvertiseOptions{NoisePort: anchorPort, NoiseHost: testBindHost}, t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("StartAnchorAdvertiser: %v", err)
	}

	joinPort := freePort(t)
	js, err := StartJoinServer(provider, JoinServerOptions{Host: testBindHost, Port: joinPort, Store: store, TrustDomain: testTrustDomain}, t.TempDir(), discardLogger())
	if err != nil {
		adv.Stop()
		t.Fatalf("StartJoinServer: %v", err)
	}

	m := &clusterMember{adv: adv, js: js}
	t.Cleanup(m.stop)
	return m
}

// TestJoin_SurvivesFirstNodeLoss is the required end-to-end proof that
// member-side CSR join does not depend on the first node specifically: kill
// it, and a NEW node still joins through a SURVIVING member, receiving a
// leaf that chains to the SAME cluster CA the (now dead) first node
// originally generated.
func TestJoin_SurvivesFirstNodeLoss(t *testing.T) {
	resetJoinAttemptGuardForTest(t)

	// The replicated store every admitted member reads Key A AND join
	// tokens through. Standing in for Raft consensus across real nodes, as
	// the rest of this package's tests already do for "the replicated
	// store" (see pkg/cakey and pkg/clusterca's own mode-agnostic coverage)
	// -- the property under test is that ANY member holding this provider
	// can serve a join, not that Raft replication itself works, which is
	// go-quicraft's own test surface.
	store := kvstoretest.NewGuardedMemoryStore()
	barrier := newMockBarrier()
	provider := clusterca.NewProvider(store, barrier)
	if err := provider.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize cluster CA: %v", err)
	}
	caCert, err := provider.Certificate(context.Background())
	if err != nil {
		t.Fatalf("Certificate: %v", err)
	}
	caCertPEM, err := clusterca.CACertPEM(context.Background(), provider)
	if err != nil {
		t.Fatalf("CACertPEM: %v", err)
	}

	// Two already-admitted members: the first node, and a second member
	// that joined it at some point in the past (that join is not
	// re-exercised here; what matters is that it is ALSO backed by the
	// shared provider and store, exactly as a real second member reading
	// the replicated store would be).
	firstNode := startClusterMember(t, provider, caCertPEM, store)
	secondMember := startClusterMember(t, provider, caCertPEM, store)

	// Kill the first node.
	firstNode.stop()
	if _, err := net.DialTimeout("tcp", firstNode.js.Addr(), 200*time.Millisecond); err == nil {
		t.Fatal("first node's join listener is still reachable after Stop; the kill was not real")
	}

	// An admin mints a single-use token bound to the new node's identity
	// before it ever dials anyone -- the SAME replicated store either
	// surviving member would check it against.
	joinToken := mintTestJoinToken(t, store, "127.0.0.1:63099")

	// A brand-new, third node joins through the SURVIVING member only.
	opts := &Options{
		RaftAddress: "127.0.0.1:63099",
		TrustDomain: "test.cluster",
		DataDir:     t.TempDir(),
		Bootstrap:   secondMember.bootstrap(joinToken),
	}
	mat, err := Join(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("Join through the surviving member failed: %v", err)
	}
	if len(mat.CAKeyPEM) != 0 {
		t.Fatal("joined material must never carry the cluster CA private key")
	}

	leafBlock, _ := pem.Decode(mat.CertPEM)
	if leafBlock == nil {
		t.Fatal("joined material has no leaf certificate PEM")
	}
	leaf, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if err := leaf.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("the new node's leaf does not chain to the original cluster CA: %v", err)
	}

	// Local state: the joined node's own cert material is cached, with no
	// CA key file anywhere -- consistent with every other path in this
	// package.
	if _, err := os.Stat(filepath.Join(opts.DataDir, "ca-key.pem")); !os.IsNotExist(err) {
		t.Fatalf("a joined node must never cache a CA key file (stat err = %v)", err)
	}
	role, found, err := loadRole(opts.DataDir)
	if err != nil {
		t.Fatalf("loadRole: %v", err)
	}
	if !found || role != RoleJoined {
		t.Fatalf("role = %q (found=%v), want %q", role, found, RoleJoined)
	}
}

// TestJoin_TokenlessApprovalQueue_PollsUntilApproved drives the full
// client+server loop for a joiner configured with NO join token: Join
// submits the CSR, gets back *JoinPendingError on the wire (not a failure),
// and keeps polling at JoinApprovalPollInterval until an operator calls
// ApproveJoinRequest against the SAME replicated store -- at which point
// the very next poll comes back with a leaf chained to the cluster CA.
func TestJoin_TokenlessApprovalQueue_PollsUntilApproved(t *testing.T) {
	resetJoinAttemptGuardForTest(t)

	store := kvstoretest.NewGuardedMemoryStore()
	barrier := newMockBarrier()
	provider := clusterca.NewProvider(store, barrier)
	if err := provider.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize cluster CA: %v", err)
	}
	caCert, err := provider.Certificate(context.Background())
	if err != nil {
		t.Fatalf("Certificate: %v", err)
	}
	caCertPEM, err := clusterca.CACertPEM(context.Background(), provider)
	if err != nil {
		t.Fatalf("CACertPEM: %v", err)
	}

	member := startClusterMember(t, provider, caCertPEM, store)
	bootstrap := member.bootstrap("")
	bootstrap.JoinApprovalPollInterval = 20 * time.Millisecond

	opts := &Options{
		RaftAddress: "127.0.0.1:63199",
		TrustDomain: testTrustDomain,
		DataDir:     t.TempDir(),
		Bootstrap:   bootstrap,
	}

	type joinResult struct {
		mat *clustertls.Material
		err error
	}
	resultCh := make(chan joinResult, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() {
		mat, err := Join(ctx, opts, discardLogger())
		resultCh <- joinResult{mat, err}
	}()

	// Wait for the CSR to actually land in the queue, then approve it --
	// exactly the operator action an admin CLI would trigger.
	// A list error ends the poll at once (the condition reports done) and
	// fails the test below; the pending request's ID is captured for the
	// approval.
	var requestID string
	var listErr error
	require.Eventually(t, func() bool {
		var pending []*PendingJoinRequest
		pending, listErr = ListPendingJoinRequests(context.Background(), store)
		if listErr != nil {
			return true
		}
		if len(pending) == 1 {
			requestID = pending[0].ID
			return true
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "the tokenless CSR never appeared in the pending queue")
	require.NoError(t, listErr, "ListPendingJoinRequests")
	if _, err := ApproveJoinRequest(context.Background(), store, testTrustDomain, requestID, "63199", "operator-1"); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}

	select {
	case res := <-resultCh:
		if res.err != nil {
			t.Fatalf("Join after approval failed: %v", res.err)
		}
		leafBlock, _ := pem.Decode(res.mat.CertPEM)
		if leafBlock == nil {
			t.Fatal("joined material has no leaf certificate PEM")
		}
		leaf, err := x509.ParseCertificate(leafBlock.Bytes)
		if err != nil {
			t.Fatalf("ParseCertificate: %v", err)
		}
		if err := leaf.CheckSignatureFrom(caCert); err != nil {
			t.Fatalf("the approved node's leaf does not chain to the cluster CA: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Join never returned after approval")
	}
}

// approvalWaitFixture is one signing member and a tokenless joiner whose join
// connections pass through a TCP relay the test can make drop them.
type approvalWaitFixture struct {
	store  kvstore.AtomicKVStore
	caCert *x509.Certificate
	opts   *Options

	// onConn, when set, is called for each join connection and reports
	// whether the relay drops it. Set before start.
	onConn func() (drop bool)

	ln     net.Listener
	mu     sync.Mutex
	target string
}

// start runs the relay until the test ends.
func (f *approvalWaitFixture) start(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.relay()
	}()
	t.Cleanup(func() {
		_ = f.ln.Close()
		<-done
	})
}

func (f *approvalWaitFixture) setTarget(addr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.target = addr
}

// relay accepts join connections until the listener closes, dropping those
// onConn names and forwarding the rest to the current target.
func (f *approvalWaitFixture) relay() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		if f.onConn != nil && f.onConn() {
			_ = conn.Close()
			continue
		}
		f.mu.Lock()
		target := f.target
		f.mu.Unlock()
		up, err := net.Dial("tcp", target)
		if err != nil {
			_ = conn.Close()
			continue
		}
		pipe := func(dst, src net.Conn) {
			_, _ = io.Copy(dst, src)
			_ = dst.Close()
			_ = src.Close()
		}
		go pipe(up, conn)
		go pipe(conn, up)
	}
}

// queued returns the ID of the one queued request, or "" when none is.
func (f *approvalWaitFixture) queued(t *testing.T) string {
	pending, err := ListPendingJoinRequests(context.Background(), f.store)
	if err != nil {
		t.Errorf("ListPendingJoinRequests: %v", err)
	}
	if len(pending) == 0 {
		return ""
	}
	return pending[0].ID
}

func (f *approvalWaitFixture) approve(t *testing.T, id string) {
	if _, err := ApproveJoinRequest(context.Background(), f.store, testTrustDomain, id, "63299", "operator-1"); err != nil {
		t.Errorf("ApproveJoinRequest: %v", err)
	}
}

// joinWaitTransports names the two join transports and, for each, whether the
// fixture joins over HTTPS.
var joinWaitTransports = []struct {
	name  string
	https bool
}{
	{name: "join listener", https: false},
	{name: "HTTPS", https: true},
}

func newApprovalWaitFixture(t *testing.T, https bool) *approvalWaitFixture {
	t.Helper()
	resetJoinAttemptGuardForTest(t)

	store := kvstoretest.NewGuardedMemoryStore()
	provider := clusterca.NewProvider(store, newMockBarrier())
	require.NoError(t, provider.Initialize(context.Background()))
	caCert, err := provider.Certificate(context.Background())
	require.NoError(t, err)
	caCertPEM, err := clusterca.CACertPEM(context.Background(), provider)
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	f := &approvalWaitFixture{store: store, caCert: caCert, ln: ln}

	var bootstrap BootstrapOptions
	if https {
		srv := newEnrolTLSServer(guardedJoinMux(provider, store, caCertPEM))
		t.Cleanup(srv.Close)
		sum := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
		f.target = srv.Listener.Addr().String()
		bootstrap = BootstrapOptions{
			SPKIPin:     hex.EncodeToString(sum[:]),
			ServerAddr:  f.target,
			JoinHTTPURL: "https://" + ln.Addr().String(),
		}
	} else {
		member := startClusterMember(t, provider, caCertPEM, store)
		f.target = member.js.Addr()
		bootstrap = member.bootstrap("")
		bootstrap.JoinAddr = ln.Addr().String()
	}
	bootstrap.JoinApprovalPollInterval = 20 * time.Millisecond
	f.opts = &Options{
		RaftAddress: "127.0.0.1:63299",
		TrustDomain: testTrustDomain,
		DataDir:     t.TempDir(),
		Bootstrap:   bootstrap,
	}
	return f
}

// guardedJoinMux serves the anchor and the HTTPS join routes behind the
// per-source attempt guard, answering 429 past it as pkg/api/rest does.
func guardedJoinMux(provider cakey.Provider, store kvstore.AtomicKVStore, caCertPEM []byte) http.Handler {
	const source = "https-joiner"
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ca/bootstrap", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, _ = w.Write(caCertPEM)
	})
	mux.HandleFunc(JoinReleaseHTTPPath, func(w http.ResponseWriter, _ *http.Request) {
		if !AllowJoinReleaseRead(source) {
			http.Error(w, "too many join attempts", http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write(MemberHello())
	})
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, r *http.Request) {
		if !AllowJoinAttempt(source) {
			http.Error(w, "too many join attempts", http.StatusTooManyRequests)
			return
		}
		var req JoinRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}
		resp := HandleJoinRequest(r.Context(), provider, store, testTrustDomain, &req, nil)
		if resp.Error != "" {
			w.WriteHeader(http.StatusForbidden)
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
	return mux
}

func (f *approvalWaitFixture) requireJoined(t *testing.T, mat *clustertls.Material) {
	t.Helper()
	block, _ := pem.Decode(mat.CertPEM)
	require.NotNil(t, block, "joined material has no leaf certificate PEM")
	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	require.NoError(t, leaf.CheckSignatureFrom(f.caCert))
}

// TestJoin_ApprovalWaitSurvivesDroppedConnections: once the CSR is queued,
// two dropped connections do not end the wait, and the operator's decision
// made meanwhile -- an approval or a rejection -- still decides the join.
func TestJoin_ApprovalWaitSurvivesDroppedConnections(t *testing.T) {
	for _, tr := range joinWaitTransports {
		for _, reject := range []bool{false, true} {
			name := tr.name + "/approved"
			if reject {
				name = tr.name + "/rejected"
			}
			t.Run(name, func(t *testing.T) {
				f := newApprovalWaitFixture(t, tr.https)
				var drops atomic.Int32
				f.onConn = func() bool {
					if drops.Load() == 2 {
						return false
					}
					id := f.queued(t)
					if id == "" {
						return false
					}
					if drops.Add(1) < 2 {
						return true
					}
					if !reject {
						f.approve(t, id)
					} else if _, err := RejectJoinRequest(context.Background(), f.store, id, "unknown host", "operator-1"); err != nil {
						t.Errorf("RejectJoinRequest: %v", err)
					}
					return true
				}
				f.start(t)

				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				mat, err := Join(ctx, f.opts, discardLogger())
				require.EqualValues(t, 2, drops.Load(), "dropped connections (join error: %v)", err)
				if reject {
					var refused *JoinRefusedError
					require.ErrorAs(t, err, &refused)
					return
				}
				require.NoError(t, err)
				f.requireJoined(t, mat)
			})
		}
	}
}

// logWatcher is a log sink that closes seen at the first line containing want.
type logWatcher struct {
	want string
	once sync.Once
	seen chan struct{}
}

func (w *logWatcher) Write(p []byte) (int, error) {
	if strings.Contains(string(p), w.want) {
		w.once.Do(func() { close(w.seen) })
	}
	return len(p), nil
}

// TestJoin_ApprovalWaitSurvivesRateLimit: a joiner that polls faster than the
// member's rate limit is refused, logs it, and still gets its leaf. With
// attempts refilled one at a time it also proves the release probe does not
// spend every one of them.
func TestJoin_ApprovalWaitSurvivesRateLimit(t *testing.T) {
	for _, tr := range joinWaitTransports {
		t.Run(tr.name, func(t *testing.T) {
			prev := joinAttemptRatePolicy
			t.Cleanup(func() { joinAttemptRatePolicy = prev })
			joinAttemptRatePolicy = ratelimit.Policy{RatePerSecond: 5, Burst: 2}

			f := newApprovalWaitFixture(t, tr.https)
			f.start(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			refused := &logWatcher{want: joinRetryMessage, seen: make(chan struct{})}
			go func() {
				select {
				case <-refused.seen:
					f.approve(t, f.queued(t))
				case <-ctx.Done():
				}
			}()

			mat, err := Join(ctx, f.opts, slog.New(slog.NewTextHandler(refused, nil)))
			require.NoError(t, err)
			f.requireJoined(t, mat)
		})
	}
}

// TestJoin_ApprovalWaitStopsWithContext: ctx ends the wait while every poll
// is being dropped.
func TestJoin_ApprovalWaitStopsWithContext(t *testing.T) {
	for _, tr := range joinWaitTransports {
		t.Run(tr.name, func(t *testing.T) {
			f := newApprovalWaitFixture(t, tr.https)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			drops := 0
			f.onConn = func() bool {
				if f.queued(t) == "" {
					return false
				}
				if drops++; drops == 3 {
					cancel()
				}
				return true
			}
			f.start(t)

			_, err := Join(ctx, f.opts, discardLogger())
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

// TestJoin_DroppedConnectionBeforePendingEndsTheJoin: only a member that has
// queued the CSR is waited for.
func TestJoin_DroppedConnectionBeforePendingEndsTheJoin(t *testing.T) {
	for _, tr := range joinWaitTransports {
		t.Run(tr.name, func(t *testing.T) {
			f := newApprovalWaitFixture(t, tr.https)
			var conns atomic.Int32
			f.onConn = func() bool {
				conns.Add(1)
				return true
			}
			f.start(t)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := Join(ctx, f.opts, discardLogger())
			var fetchErr *FetchError
			require.ErrorAs(t, err, &fetchErr)
			require.NoError(t, ctx.Err(), "the join waited instead of ending")
			require.EqualValues(t, 1, conns.Load(), "connections made")
		})
	}
}

// TestJoin_PinFailureAfterPendingEndsTheJoin: a server with another
// certificate at the member's address is refused, not polled.
func TestJoin_PinFailureAfterPendingEndsTheJoin(t *testing.T) {
	f := newApprovalWaitFixture(t, true)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	other := httptest.NewUnstartedServer(http.NotFoundHandler())
	other.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		NextProtos:   Protocols,
		Certificates: []tls.Certificate{{Certificate: [][]byte{certDER}, PrivateKey: key}},
	}
	ServeProtocols(other.Config)
	other.StartTLS()
	t.Cleanup(other.Close)
	f.onConn = func() bool {
		if f.queued(t) != "" {
			f.setTarget(other.Listener.Addr().String())
		}
		return false
	}
	f.start(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = Join(ctx, f.opts, discardLogger())
	require.ErrorIs(t, err, spkipin.ErrSPKIPinMismatch)
}

// TestJoinRetryable names what a waiting joiner retries and what ends it.
func TestJoinRetryable(t *testing.T) {
	op := func(name string, err error) error { return &net.OpError{Op: name, Net: "tcp", Err: err} }
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"rate limited", &FetchError{Err: errJoinRateLimited}, true},
		{"closed", &FetchError{Err: io.EOF}, true},
		{"truncated", &FetchError{Err: io.ErrUnexpectedEOF}, true},
		{"dial refused", &FetchError{Err: op("dial", syscall.ECONNREFUSED)}, true},
		{"broken pipe", &FetchError{Err: op("write", syscall.EPIPE)}, true},
		{"reset", &FetchError{Err: op("read", syscall.ECONNRESET)}, true},
		{"timeout", &FetchError{Err: &url.Error{Op: "Post", Err: os.ErrDeadlineExceeded}}, true},
		{"dial through a proxy", &FetchError{Err: op("proxyconnect", op("dial", syscall.ECONNREFUSED))}, true},
		{"TLS alert", &FetchError{Err: op("remote error", tls.AlertError(42))}, false},
		{"pin mismatch", &FetchError{Err: &url.Error{Op: "Get", Err: spkipin.ErrSPKIPinMismatch}}, false},
		{"unknown authority", &FetchError{Err: &url.Error{Op: "Get", Err: x509.UnknownAuthorityError{}}}, false},
		{"handshake incomplete", &FetchError{Err: ErrHandshakeIncomplete}, false},
		{"unknown", &FetchError{Err: errors.New("other")}, false},
		{"rejection", &JoinRefusedError{Reason: "no"}, false},
		{"not a fetch", io.EOF, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, joinRetryable(tc.err))
		})
	}
}

// TestReleaseRecentlyPassed: only a tokenless join, and only shortly after
// the probe passed, skips the release probe.
func TestReleaseRecentlyPassed(t *testing.T) {
	now, old := time.Now(), time.Now().Add(-joinReleaseReuse)
	require.True(t, (&JoinClientOptions{releasePassedAt: &now}).releaseRecentlyPassed())
	require.False(t, (&JoinClientOptions{releasePassedAt: &now, Token: "tok"}).releaseRecentlyPassed())
	require.False(t, (&JoinClientOptions{releasePassedAt: &old}).releaseRecentlyPassed())
	require.False(t, (&JoinClientOptions{releasePassedAt: new(time.Time)}).releaseRecentlyPassed())
	require.False(t, (&JoinClientOptions{}).releaseRecentlyPassed())
}

// TestJoin_SPKIDirectEndToEnd drives Join's SPKI/Direct branch end to end:
// TestJoin_SurvivesFirstNodeLoss above exercises the Noise_NK branch, but
// Join itself has two independent branches (joinNoiseConfigured selects
// between them) and nothing in this package drove the other one through
// Join directly -- only through cmd/qrdbd's own operator-wiring test, whose
// coverage is attributed to cmd/qrdbd's profile, not this package's.
func TestJoin_SPKIDirectEndToEnd(t *testing.T) {
	caCert, bootstrap := startSPKIJoinFixture(t, "127.0.0.1:63098")
	opts := &Options{
		RaftAddress: "127.0.0.1:63098",
		TrustDomain: "test.cluster",
		DataDir:     t.TempDir(),
		Bootstrap:   bootstrap,
	}
	mat, err := Join(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("Join (SPKI/Direct): %v", err)
	}
	if len(mat.CAKeyPEM) != 0 {
		t.Fatal("joined material must never carry the cluster CA private key")
	}

	leafBlock, _ := pem.Decode(mat.CertPEM)
	if leafBlock == nil {
		t.Fatal("joined material has no leaf certificate PEM")
	}
	leaf, err := x509.ParseCertificate(leafBlock.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if err := leaf.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("the new node's leaf does not chain to the cluster CA: %v", err)
	}

	role, found, err := loadRole(opts.DataDir)
	if err != nil {
		t.Fatalf("loadRole: %v", err)
	}
	if !found || role != RoleJoined {
		t.Fatalf("role = %q (found=%v), want %q", role, found, RoleJoined)
	}
}

// TestJoin_RefusesLeafForWrongAnchor proves Join verifies the returned leaf
// actually chains to the anchor THIS joiner fetched: the join route here
// signs with a DIFFERENT cluster CA than the one served at /v1/ca/bootstrap
// -- standing in for a signing-member or transport defect that answers a
// join with a leaf for a different cluster entirely -- and Join must refuse
// it with *JoinedLeafVerifyError rather than persisting it.
func TestJoin_RefusesLeafForWrongAnchor(t *testing.T) {
	anchorProvider := newTestClusterCAProvider(t)
	anchorCertPEM, err := clusterca.CACertPEM(context.Background(), anchorProvider)
	if err != nil {
		t.Fatalf("CACertPEM (anchor): %v", err)
	}

	// A second, unrelated cluster CA: the join route signs with THIS one,
	// never the anchor served above.
	wrongProvider := newTestClusterCAProvider(t)
	store := kvstore.NewMemoryKVStore()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ca/bootstrap", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, _ = w.Write(anchorCertPEM)
	})
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, r *http.Request) {
		var req JoinRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid request body", http.StatusBadRequest)
			return
		}
		resp := HandleJoinRequest(r.Context(), wrongProvider, store, testTrustDomain, &req, nil)
		respBody, err := json.Marshal(resp)
		if err != nil {
			http.Error(w, "marshal failed", http.StatusInternalServerError)
			return
		}
		if resp.Error != "" {
			w.WriteHeader(http.StatusForbidden)
		}
		_, _ = w.Write(respBody)
	})
	srv := newEnrolTLSServer(mux)
	defer srv.Close()
	sum := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
	pin := hex.EncodeToString(sum[:])
	serverAddr := strings.TrimPrefix(srv.URL, "https://")
	token := mintTestJoinToken(t, store, "127.0.0.1:63099")

	opts := &Options{
		RaftAddress: "127.0.0.1:63099",
		TrustDomain: "test.cluster",
		DataDir:     t.TempDir(),
		Bootstrap: BootstrapOptions{
			SPKIPin:     pin,
			ServerAddr:  serverAddr,
			JoinHTTPURL: srv.URL,
			JoinToken:   token,
		},
	}
	_, err = Join(context.Background(), opts, discardLogger())
	var verifyErr *JoinedLeafVerifyError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("Join with a leaf signed by the wrong CA = %v, want *JoinedLeafVerifyError", err)
	}

	if _, found, _ := loadRole(opts.DataDir); found {
		t.Fatal("a refused join must not persist a role file")
	}
}
