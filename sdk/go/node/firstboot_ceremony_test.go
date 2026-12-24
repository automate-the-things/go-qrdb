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

//go:build !integration

package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// ceremonyHandoffBarrier returns a real, unsealed *seal.StorageBarrier
// backed by an in-memory backend -- everything ceremony.CeremonyService
// needs to run a real Initialize, without any daemon-specific scaffolding.
func ceremonyHandoffBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-password"))
	require.NoError(t, err)
	b, err := seal.NewStorageBarrier(
		ceremonyHandoffLogger(),
		seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "test/root-key"},
		strategy,
	)
	require.NoError(t, err)
	require.NoError(t, b.Initialize(context.Background(), seal.MustCredentials(context.Background(), []byte("test-master-password"))))
	return b
}

// ceremonyHandoffCA generates a self-signed ECDSA CA certificate and key,
// wrapped as a real ceremony.CeremonyCA (ceremony.LocalCA) -- the production
// CeremonyCA implementation, not a test double.
func ceremonyHandoffCA(t *testing.T) (ca *ceremony.LocalCA, certPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ceremony-handoff test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	ca, err = ceremony.NewLocalCA(certPEM, keyPEM)
	require.NoError(t, err)
	return ca, certPEM
}

// TestNode_FirstBootWithCeremony_BoundAdminLogsInUnderRequired is the
// go-qrdb#548 parity proof for sdk/go/node: an embedder running a real
// ceremony, writing its issued admin credential to the durable hand-off,
// and running first boot through Node.FirstBootWithCeremony ends up with a
// bootstrap admin that can log in by certificate under the default
// auth.mtls_binding_policy "required" -- the SAME wiring
// (firstboot.ResolveAdminCertForFirstBoot / AdminCertPoolFromCABundle /
// UserCertBinder) cmd/qrdbd's own first boot uses, not a copy of it.
func TestNode_FirstBootWithCeremony_BoundAdminLogsInUnderRequired(t *testing.T) {
	ctx := context.Background()

	// A real ceremony, issuing the admin's credential via the generate path
	// (AdminGenerate, go-qrdb#548 review: there is no credential-less
	// default): the ceremony mints a key pair and signs it itself,
	// returning the key exactly once.
	ca, caCertPEM := ceremonyHandoffCA(t)
	cfg := &ceremony.CeremonyConfig{}
	svc, err := ceremony.NewCeremonyService(cfg, ceremonyHandoffBarrier(t), ceremonyHandoffLogger())
	require.NoError(t, err)
	svc.SetPINBackend(pintest.NewBackend(t))
	// The ceremony names the admin's tenant under the trust domain the
	// node below pins, as the lifecycle wires it from the same config.
	svc.SetTrustDomain(qrdbconfig.DefaultConfig().Auth.EffectiveClusterTrustDomain())
	initResult, err := svc.Initialize(ctx, ca, &ceremony.InitializeOptions{
		SOPin: "test-so-pin", UserPin: "test-user-pin",
		Hostname: "localhost", SANs: []string{"localhost"}, AdminGenerate: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, initResult.AdminCertPEM)
	require.NotEmpty(t, initResult.AdminKeyPEM)

	// A fresh standalone REST node with no admin yet. The server's own TLS
	// identity comes from an UNRELATED CA (qrdbdharness) -- the point is
	// that the admin's certificate chains to the CEREMONY's CA via
	// ClientCAs, not that client and server share a root.
	certDir := t.TempDir()
	serverCA, err := qrdbdharness.NewCA(certDir)
	require.NoError(t, err)
	serverKP, err := serverCA.Issue(certDir, qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	require.NoError(t, err)
	serverCert, err := serverKP.TLSCertificate()
	require.NoError(t, err)

	clientCAs := x509.NewCertPool()
	require.True(t, clientCAs.AppendCertsFromPEM(caCertPEM))
	tlsCfg := tlstest.Listener(t, nil, tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    clientCAs,
		ClientAuth:   tls.VerifyClientCertIfGiven,
	})

	nodeCfg := qrdbconfig.DefaultConfig()
	nodeCfg.Raft.DataDir = t.TempDir()
	nodeCfg.Storage.Backend = string(database.BackendMemory)
	nodeCfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	nodeCfg.Protocols.REST = true
	nodeCfg.Protocols.GRPC = false
	nodeCfg.Protocols.QUIC = false
	nodeCfg.Protocols.Unix = false
	nodeCfg.Protocols.MCP = false
	nodeCfg.Server.Host = "127.0.0.1"
	nodeCfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(ctx, nodeCfg, []server.ServerOption{server.WithTLS(tlsCfg)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	// The durable hand-off: write the ceremony-issued cert, then run first
	// boot through FirstBootWithCeremony -- the shared wiring under test.
	store := PendingAdminCertStore(n.Services().KV)
	require.NoError(t, firstboot.WritePendingAdminCert(ctx, store, initResult.AdminCertPEM))

	result, err := n.FirstBootWithCeremony(ctx, store, caCertPEM, 2*time.Second, withSystemSO(t, firstboot.Dependencies{
		Tenants:      n.Services().Tenant,
		Users:        n.UserService(),
		Roles:        n.Services().Role,
		RoleResolver: n.Services().Role,
		Logger:       ceremonyHandoffLogger(),
	}))
	require.NoError(t, err)
	require.True(t, result.AdminCreated)

	// The pending record is marked consumed once the binding commits, as a
	// one-way state transition -- never deleted (go-qrdb#560 review item
	// 8) -- so it stays readable, but a later node can never recreate it:
	// WritePendingAdminCert's create-if-absent race only ever has one
	// winner, permanently.
	consumed, getErr := store.Get(ctx, firstboot.PendingAdminCertKey)
	require.NoError(t, getErr, "the consumed record must remain readable, never deleted")
	require.NotEmpty(t, consumed)

	writeErr := firstboot.WritePendingAdminCert(ctx, store, []byte("late-arriving-cert-pem"))
	var alreadyPending *firstboot.AdminCredentialAlreadyPendingError
	require.ErrorAs(t, writeErr, &alreadyPending, "a consumed record must still refuse a later WritePendingAdminCert, exactly as a merely-pending one does")

	// The bound admin logs in by certificate under "required", over real
	// mTLS against the node's own REST listener.
	adminTLSCert, err := tls.X509KeyPair(initResult.AdminCertPEM, initResult.AdminKeyPEM)
	require.NoError(t, err)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{adminTLSCert},
		RootCAs:      serverCA.Pool,
		MinVersion:   tls.VersionTLS13,
	}}}
	resp, err := client.Get("https://" + n.Server().RESTAddr() + "/status")
	require.NoError(t, err)
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode,
		"the ceremony-issued, FirstBootWithCeremony-bound admin certificate must authenticate")
}

// ceremonyHandoffLogger returns a quiet logger for the ceremony-handoff test
// fixtures.
func ceremonyHandoffLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// TestNode_FirstBootWithCeremony_FreshUnboundNodeEntersAwaitingWithoutRestart
// is the go-qrdb#560 re-review item 4 regression test for the probe's
// decision ordering: wireClientAndServer (inside NewStandaloneNode) decides
// n's "awaiting admin credential" probe BEFORE first boot has ever run, so
// on a truly fresh node -- no admin user yet -- that decision always finds
// "nothing to lock out" and leaves the probe not-awaiting. Without
// FirstBootWithCeremony re-deciding it afterward
// (reconcileAwaitingAdminCredential), a first boot that creates the admin
// with NO certificate to bind would leave the node reporting not-awaiting
// anyway -- wrong, and only correctable by a restart, which is exactly what
// this fix removes the need for.
func TestNode_FirstBootWithCeremony_FreshUnboundNodeEntersAwaitingWithoutRestart(t *testing.T) {
	ctx := context.Background()

	certDir := t.TempDir()
	serverCA, err := qrdbdharness.NewCA(certDir)
	require.NoError(t, err)
	serverKP, err := serverCA.Issue(certDir, qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	require.NoError(t, err)
	serverCert, err := serverKP.TLSCertificate()
	require.NoError(t, err)
	tlsCfg := tlstest.Listener(t, nil, tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{serverCert},
	})

	nodeCfg := qrdbconfig.DefaultConfig()
	nodeCfg.Raft.DataDir = t.TempDir()
	nodeCfg.Storage.Backend = string(database.BackendMemory)
	nodeCfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	nodeCfg.Protocols.REST = true
	nodeCfg.Protocols.GRPC = false
	nodeCfg.Protocols.QUIC = false
	nodeCfg.Protocols.Unix = false
	nodeCfg.Protocols.MCP = false
	nodeCfg.Server.Host = "127.0.0.1"
	nodeCfg.Server.AdminPort = freeTCPPort(t)

	n, err := NewStandaloneNode(ctx, nodeCfg, []server.ServerOption{server.WithTLS(tlsCfg)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	// wireClientAndServer's own decision, made before first boot has ever
	// run: no admin exists yet, so it correctly finds "not awaiting" --
	// but that is this fix's precondition, not its assertion.
	require.NotNil(t, n.awaitingAdminCredentialProbe)
	require.False(t, n.awaitingAdminCredentialProbe.AwaitingAdminCredential(),
		"a node with no admin user yet must not report awaiting before first boot has run")

	// No pending-admin-cert record was ever written, and deps configures no
	// credential path at all -- the ordinary "ceremony never ran on this
	// node" case ResolveAdminCertForFirstBoot tolerates (NoPendingAdminCredentialError)
	// by proceeding with no certificate to bind.
	store := PendingAdminCertStore(n.Services().KV)
	result, err := n.FirstBootWithCeremony(ctx, store, nil, 200*time.Millisecond, withSystemSO(t, firstboot.Dependencies{
		Tenants:      n.Services().Tenant,
		Users:        n.UserService(),
		Roles:        n.Services().Role,
		RoleResolver: n.Services().Role,
		Logger:       ceremonyHandoffLogger(),
	}))
	require.NoError(t, err)
	require.True(t, result.AdminCreated)

	// The decision this fix adds: re-run immediately after first boot, in
	// the SAME call, with no restart in between.
	require.True(t, n.awaitingAdminCredentialProbe.AwaitingAdminCredential(),
		"a fresh node whose first boot just created an unbound admin must report awaiting without a restart")
}

// soHandoffFailingStore is the node's own pending store whose writes of the
// system SO record fail, as a store that loses quorum after enrollment does.
type soHandoffFailingStore struct {
	firstboot.PendingAdminCertStore
}

func (s soHandoffFailingStore) Put(ctx context.Context, key string, value []byte) error {
	if key == firstboot.PendingSystemSOKey {
		return errors.New("store unavailable")
	}
	return s.PendingAdminCertStore.Put(ctx, key, value)
}

// soHandoffNode is a standalone node whose store holds the system SO record
// a real ceremony issued (with the admin's), before first boot has run.
func soHandoffNode(t *testing.T) (*Node, firstboot.PendingAdminCertStore, []byte, firstboot.Dependencies) {
	t.Helper()
	ctx := context.Background()
	ca, caCertPEM := ceremonyHandoffCA(t)
	svc, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{}, ceremonyHandoffBarrier(t), ceremonyHandoffLogger())
	require.NoError(t, err)
	svc.SetPINBackend(pintest.NewBackend(t))
	svc.SetTrustDomain(qrdbconfig.DefaultConfig().Auth.EffectiveClusterTrustDomain())
	soKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: "secofficer"},
	}, soKey)
	require.NoError(t, err)
	initResult, err := svc.Initialize(ctx, ca, &ceremony.InitializeOptions{
		SOPin: "test-so-pin", UserPin: "test-user-pin",
		Hostname: "localhost", SANs: []string{"localhost"}, AdminGenerate: true,
		SOUsername: "secofficer",
		SOCSRPEM:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}),
	})
	require.NoError(t, err)

	nodeCfg := qrdbconfig.DefaultConfig()
	nodeCfg.Raft.DataDir = t.TempDir()
	nodeCfg.Storage.Backend = string(database.BackendMemory)
	nodeCfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	nodeCfg.Protocols.REST = false
	nodeCfg.Protocols.GRPC = false
	nodeCfg.Protocols.QUIC = false
	nodeCfg.Protocols.Unix = false
	nodeCfg.Protocols.MCP = false
	n, err := NewStandaloneNode(ctx, nodeCfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	store := PendingAdminCertStore(n.Services().KV)
	require.NoError(t, firstboot.WritePendingAdminCert(ctx, store, initResult.AdminCertPEM))
	require.NoError(t, firstboot.WriteIssuedSystemSOIfAny(ctx, svc, store, nil))
	so, err := firstboot.PendingSystemSO(ctx, store)
	require.NoError(t, err)
	require.NotNil(t, so, "the ceremony must have issued a system SO")
	pins, err := auth.NewSOAuthenticator(kvstore.NewMemoryKVStore(), audit.NewRingBuffer(64), ceremonyHandoffLogger())
	require.NoError(t, err)
	deps := firstboot.Dependencies{
		Tenants:      n.Services().Tenant,
		Users:        n.UserService(),
		Roles:        n.Services().Role,
		RoleResolver: n.Services().Role,
		SOPINs:       pins,
		Logger:       ceremonyHandoffLogger(),
	}
	return n, store, caCertPEM, deps
}

// TestNode_FirstBootWithCeremony_SOHandoffConsumeFaultFailsTheBoot: a first
// boot that enrolled the recorded SO but cannot mark its record consumed
// must not report the boot successful, as cmd/qrdbd/start.go does not.
func TestNode_FirstBootWithCeremony_SOHandoffConsumeFaultFailsTheBoot(t *testing.T) {
	ctx := context.Background()
	n, store, caCertPEM, deps := soHandoffNode(t)

	result, err := n.FirstBootWithCeremony(ctx, soHandoffFailingStore{store}, caCertPEM, 2*time.Second, deps)
	var storeErr *firstboot.PendingAdminCertStoreError
	require.ErrorAs(t, err, &storeErr)
	require.Equal(t, "consume system SO", storeErr.Op)
	require.Nil(t, result)
	require.False(t, firstboot.SystemSOConsumed(ctx, store))
}

// TestNode_FirstBootWithCeremony_WithdrawnSOBindingIsNotReAdded: once a first
// boot enrolled the recorded SO, its record is consumed, so a later first
// boot never re-binds the certificate the SO's operator withdrew.
func TestNode_FirstBootWithCeremony_WithdrawnSOBindingIsNotReAdded(t *testing.T) {
	ctx := context.Background()
	n, store, caCertPEM, deps := soHandoffNode(t)

	result, err := n.FirstBootWithCeremony(ctx, store, caCertPEM, 2*time.Second, deps)
	require.NoError(t, err)
	require.NotZero(t, result.SOUserID)
	require.True(t, firstboot.SystemSOConsumed(ctx, store))

	users := n.UserService()
	so, err := users.GetUser(ctx, result.SOUserID)
	require.NoError(t, err)
	require.NotEmpty(t, so.CertBindings)
	for _, b := range so.CertBindings {
		_, err := users.RemoveCertBinding(ctx, so.ID, b.Thumbprint)
		require.NoError(t, err)
	}

	_, err = n.FirstBootWithCeremony(ctx, store, caCertPEM, 2*time.Second, deps)
	require.NoError(t, err)
	so, err = users.GetUser(ctx, result.SOUserID)
	require.NoError(t, err)
	require.Empty(t, so.CertBindings, "a second first boot re-bound the SO's withdrawn certificate")
}

// A standalone FIPS node raises the isolation floor to strict before the
// ceremony hand-off runs, and the hand-off still completes.
func TestNode_FirstBootWithCeremony_FIPSFloorStrictBeforeTheCeremony(t *testing.T) {
	withFIPS(t, true, 10*time.Second)
	n := newBareStandaloneNode(t)
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))
	store := &floorCheckedStore{
		PendingAdminCertStore: PendingAdminCertStore(n.Services().KV),
		floor:                 func() tenant.ClusterIsolationPolicy { return storedFloor(t, n) },
	}
	result, err := n.FirstBootWithCeremony(context.Background(), store, nil, 100*time.Millisecond,
		withSystemSO(t, firstboot.Dependencies{
			Tenants:      n.Services().Tenant,
			Users:        n.UserService(),
			Roles:        n.Services().Role,
			RoleResolver: n.Services().Role,
			Logger:       ceremonyHandoffLogger(),
		}))
	require.NoError(t, err)
	require.True(t, result.AdminCreated)
	require.True(t, store.read.Load(), "the ceremony hand-off never read its store")
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, store.floorAtRead,
		"the ceremony read its store before the floor was strict")
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, storedFloor(t, n))
}

// A FIPS node whose isolation-floor features never activate returns the
// unconfirmed floor before the ceremony resolves the admin certificate.
func TestNode_FirstBootWithCeremony_FIPSFloorUnconfirmedIsReturned(t *testing.T) {
	store := &floorCheckedStore{}
	requireFloorUnconfirmed(t, func(n *Node, deps firstboot.Dependencies) (*firstboot.Result, error) {
		return n.FirstBootWithCeremony(context.Background(), store, nil, 0, deps)
	})
	require.False(t, store.read.Load(), "the ceremony resolved the admin certificate with the floor unconfirmed")
}

// floorCheckedStore records whether the ceremony hand-off read it and the
// stored isolation floor at its first read.
type floorCheckedStore struct {
	firstboot.PendingAdminCertStore
	floor       func() tenant.ClusterIsolationPolicy
	read        atomic.Bool
	floorAtRead tenant.ClusterIsolationPolicy
}

func (s *floorCheckedStore) Get(ctx context.Context, key string) ([]byte, error) {
	if !s.read.Swap(true) && s.floor != nil {
		s.floorAtRead = s.floor()
	}
	if s.PendingAdminCertStore == nil {
		return nil, errors.New("floorCheckedStore: no backing store")
	}
	return s.PendingAdminCertStore.Get(ctx, key)
}
