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

//go:build !integration

package node

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// certSource narrows cert.CertProvider to the clienttrust.CertSource
// capability this test needs (CACertPEMs' multi-tenant enumeration), the
// same type assertion pkg/clienttrust.Pool itself performs.
type certSource interface {
	CACertPEMs(ctx context.Context) ([][]byte, error)
}

// TestClusteredNode_KeyBCacheEvictionPropagatesToEveryNode is go-qrdb#591's
// review, item 1's multi-node proof: a tenant's Key B CA material deletion
// -- replicated through Raft like any other write -- evicts EVERY node's
// own cached per-tenant cakey.SoftwareProvider independently, not only the
// node that performed the delete, and a subsequent certificate issuance on
// each node establishes a FRESH CA rather than continuing to serve the
// deleted one out of memory.
//
// This does NOT literally delete a tenant and recreate it under the SAME
// id through pkg/tenant's own DeleteTenant/CreateTenant. A tombstoned
// tenant id is retired PERMANENTLY by design
// (pkg/tenant/tombstone.go: "a deleted id is retired, not released" --
// CreateTenant refuses a tombstoned id forever, which is itself a
// deliberate security property -- a new principal must never silently
// read a previous principal's data under a reused id -- that this review
// must not defeat to make a test pass). Today's tenant teardown also does
// not itself delete __sys:cert_ca/{tenantID}/ records, so DeleteTenant
// alone has no externally observable effect on CACertPEMs' output here to
// test against (see pkg/cert/watch_eviction_test.go's tombstone-triggered
// tests for what DeleteTenant's tombstone write DOES prove: eviction and
// OnInvalidate firing, independent of whether anything else changed).
//
// What IS both achievable and faithful to the property under review --
// eviction, and the fresh-CA consequence of it, propagating to every
// replica, not just the one that issued the write -- is simulating the
// trigger WatchForDeletions actually reacts to: __sys:cert_ca/ material
// and certificate records disappearing. Deleted here through the node's
// own privileged KV service (n.Services().KV), which a real admin
// operation or a future reclamation step would use, never through the
// confined ordinary client.
func TestClusteredNode_KeyBCacheEvictionPropagatesToEveryNode(t *testing.T) {
	// An auth-disabled node serves no tenant but the system tenant under a
	// strict cluster floor, and a FIPS-140 build sets that floor at boot
	// (tenant.StrictIsolationAuthDisabledError): this test of tenant data on
	// an auth-disabled node runs as a non-FIPS build would.
	withoutFIPSFloor(t)
	ca, replicas := newFormationReplicas(t, 3)
	// formationConfig itself leaves Seal disabled (it is tuned for pure
	// leader-election/replication-identity tests); this test needs
	// DefaultCertProvider actually constructed (lifecycle.BuildServices
	// only does so when a BarrierRegistry exists), so seal is turned on
	// here with the simplest strategy -- no ceremony, no explicit Unseal
	// call needed, exactly like sdk/go/conformance's own single-node
	// cells. Strict separation of duties (forced under FIPS 140-3) refuses
	// a tenant without an SO, whose PIN tenant create commits to the SO PIN
	// store, as cmd/qrdbd wires it.
	soPINs, err := auth.NewSOAuthenticator(kvstore.NewMemoryKVStore(), audit.NewRingBuffer(64), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("SO PIN store: %v", err)
	}
	nodes, err := bootFormationClusterWith(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	}, func(cfg *qrdbconfig.Config) {
		cfg.Seal.Enabled = true
		cfg.Seal.Strategy = "none"
	}, server.WithSOAuthenticator(soPINs))
	if err != nil {
		t.Fatalf("bootFormationClusterWith: %v", err)
	}
	leader := awaitAgreedLeader(t, nodes)
	leaderNode := nodes[leader-1]

	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()

	const tenantID = "acme"
	_, adminCSRPEM, err := certtest.NewCSR("acme-admin")
	if err != nil {
		t.Fatalf("certtest.NewCSR: %v", err)
	}
	_, soCSRPEM, err := certtest.NewCSR("acme-so")
	if err != nil {
		t.Fatalf("certtest.NewCSR(SO): %v", err)
	}
	if _, err := leaderNode.Client().Tenants().CreateTenant(ctx, &transport.CreateTenantRequest{
		ID:            tenantID,
		Name:          "Acme Corp",
		IsolationType: transport.TenantIsolationPrefix,
		AdminUsername: "admin",
		AdminCSRPEM:   string(adminCSRPEM),
		SOUsername:    "acme-so",
		SOCSRPEM:      string(soCSRPEM),
		SOPin:         transport.Secret("acme-so-pin-1234"),
	}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := certtest.Generate(ctx, leaderNode.Services().CertProv, &certtest.Request{
		Username: "alice", TenantID: tenantID,
	}); err != nil {
		t.Fatalf("IssueClientCert (establish): %v", err)
	}

	// Force every node -- including followers, which never themselves
	// signed anything for this tenant -- to discover and cache its CA via
	// CACertPEMs, exactly as the dynamic trust pool's own resolution would
	// on a real handshake. This also confirms the material/certificate
	// records committed on the leader have actually replicated.
	originalCerts := make([][]byte, len(nodes))
	for i, n := range nodes {
		src, ok := n.Services().CertProv.(certSource)
		if !ok {
			t.Fatalf("replica %d: CertProv is %T, want one implementing CACertPEMs", replicas[i].id, n.Services().CertProv)
		}
		pollUntilNoErr(t, ctx, func() error {
			pems, perr := src.CACertPEMs(ctx)
			if perr != nil {
				return perr
			}
			if len(pems) != 1 {
				return errNotReplicatedYet
			}
			originalCerts[i] = pems[0]
			return nil
		})
	}

	// Delete acme's Key B material and certificate through the PRIVILEGED,
	// unconfined KV service -- a confined ordinary caller cannot reach
	// these keys at all (go-qrdb#591's review, B1) -- on the leader. This
	// is a real, replicated write: every follower's own state machine
	// applies it and feeds every follower's own watch.Hub independently.
	if err := leaderNode.Services().KV.Delete(ctx, "__sys:cert_ca/"+tenantID+"/material"); err != nil {
		t.Fatalf("Delete(material): %v", err)
	}
	if err := leaderNode.Services().KV.Delete(ctx, "__sys:cert_ca/"+tenantID+"/certificate"); err != nil {
		t.Fatalf("Delete(certificate): %v", err)
	}

	// Every node -- the leader AND every follower, none of which ran the
	// delete themselves except the leader -- must independently evict its
	// own cache and establish a FRESH CA distinct from the one it cached
	// before.
	for i, n := range nodes {
		src := n.Services().CertProv.(certSource)
		pollUntilNoErr(t, ctx, func() error {
			if _, perr := certtest.Generate(ctx, n.Services().CertProv, &certtest.Request{
				Username: "alice", TenantID: tenantID,
			}); perr != nil {
				return perr
			}
			pems, perr := src.CACertPEMs(ctx)
			if perr != nil {
				return perr
			}
			if len(pems) != 1 {
				return errNotReplicatedYet
			}
			if string(pems[0]) == string(originalCerts[i]) {
				return errStillStale
			}
			return nil
		})
	}
}

// clusterLoginCA is one tenant's login CA (Key B), held outside the cluster as
// an embedder's own key store would hold it.
type clusterLoginCA struct {
	cert   *x509.Certificate
	signer crypto.Signer
}

// clusterLoginCAs hands every replica the same login CA for each tenant.
type clusterLoginCAs map[string]*clusterLoginCA

var _ cakey.ProviderFactory = clusterLoginCAs(nil)

func (k clusterLoginCAs) ProviderForTenant(tenantID string) (cakey.Provider, error) {
	ca, ok := k[tenantID]
	if !ok {
		return nil, &cakey.NotInitializedError{}
	}
	return cakey.Adapter{
		SignerFunc:      func(context.Context) (crypto.Signer, error) { return ca.signer, nil },
		CertificateFunc: func(context.Context) (*x509.Certificate, error) { return ca.cert, nil },
	}, nil
}

func (k clusterLoginCAs) TenantIDs(context.Context) ([]string, error) {
	return slices.Sorted(maps.Keys(k)), nil
}

func newClusterLoginCA(t *testing.T, cn string) *clusterLoginCA {
	t.Helper()
	key, _, err := certtest.NewKey()
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA %s: %v", cn, err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA %s: %v", cn, err)
	}
	return &clusterLoginCA{cert: c, signer: key}
}

// TestClusteredNode_DelegationHoldsOnEveryNode proves a certificate delegation
// is a cluster-wide grant: under a policy put on node 1, a certificate minted
// on node 2 acts on node 3 in the delegating tenant and nowhere else, and a
// revocation or a policy delete on node 1 refuses the very next call on node 3
// and the very next mint on node 2. Those two checks are not polled: the next
// use is what is promised, whatever a node's own caches hold.
func TestClusteredNode_DelegationHoldsOnEveryNode(t *testing.T) {
	const (
		delegating = "dcluster-a"
		other      = "dcluster-b"
	)
	// The role-grant registry is process-wide, so the name is unique to a run.
	principal := "dcluster-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	permission.RegisterRoleGrant(principal, permission.RolesList)

	ca, replicas := newFormationReplicas(t, 3)
	soPINs, err := auth.NewSOAuthenticator(kvstore.NewMemoryKVStore(), audit.NewRingBuffer(64), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("SO PIN store: %v", err)
	}
	trail, err := audit.OpenTrailIn(t.TempDir(), audit.DefaultTrailFile)
	if err != nil {
		t.Fatalf("OpenTrailIn: %v", err)
	}
	t.Cleanup(func() { _ = trail.Close() })
	nodes, err := bootFormationClusterObserved(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	}, func(cfg *qrdbconfig.Config) {
		cfg.Auth.Enabled = nil // the default, on: this is an authorization test
		// The default revocation cache window stays: a delegation's
		// revocation is read on the very next use even inside it.
		cfg.Auth.RevocationCacheTTL = ""
		cfg.Seal.Enabled = true
		cfg.Seal.Strategy = "none"
		cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: t.TempDir()}}
	}, nil, []NodeOption{
		WithServicePrincipal(principal),
		WithCertKeyProviderFactory(clusterLoginCAs{
			delegating: newClusterLoginCA(t, delegating+"-login-ca"),
			other:      newClusterLoginCA(t, other+"-login-ca"),
		}),
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(&quota.Entitlements{
			AllowedIsolationModes:     []string{quota.IsolationModeBarrier},
			AllowSystemManagedBarrier: true,
			AllowVolumeStorage:        true,
			AllowedVolumePools:        []string{"default"},
		}),
	}, server.WithAuditLogger(trail), server.WithSOAuthenticator(soPINs))
	if err != nil {
		t.Fatalf("bootFormationClusterObserved: %v", err)
	}
	leaderNode := nodes[awaitAgreedLeader(t, nodes)-1]
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()

	awaitActivatedFeatures(t, ctx, nodes)

	pools, ok := leaderNode.BarrierRegistry().VolumeService()
	if !ok {
		t.Fatal("the leader attached no volume catalog")
	}
	if _, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	for _, id := range []string{delegating, other} {
		_, adminCSRPEM, err := certtest.NewCSR(id + "-admin")
		if err != nil {
			t.Fatalf("NewCSR: %v", err)
		}
		_, soCSRPEM, err := certtest.NewCSR(id + "-so")
		if err != nil {
			t.Fatalf("NewCSR(SO): %v", err)
		}
		if _, err := leaderNode.Services().TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
			ID: id, Name: id, IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: true,
			AdminUsername: id + "-admin", AdminCSRPEM: adminCSRPEM,
			SOUsername: id + "-so", SOCSRPEM: soCSRPEM, SOPIN: []byte(id + "-so-pin-1234"),
		}); err != nil {
			t.Fatalf("OnboardTenant(%s): %v", id, err)
		}
	}
	// Both tenants serve on every node before the delegation is exercised, so
	// a refusal below is the delegation's and not a tenant still arriving.
	for i, n := range nodes {
		for _, id := range []string{delegating, other, tenantid.System} {
			pollUntilNoErr(t, ctx, func() error {
				if _, err := n.Services().Role.ListRoles(tenant.WithTenantID(ctx, id), &role.ListRolesRequest{TenantID: id}); err != nil {
					return fmt.Errorf("replica %d, tenant %s: %w", replicas[i].id, id, err)
				}
				return nil
			})
		}
	}

	policyNode, mintNode, callNode := nodes[0], nodes[1], nodes[2]
	// Which node leads is read before each step, so the test knows that it
	// covered a node that serves the operation without leading.
	var onFollowers []string
	step := func(name string, replica uint64) {
		t.Helper()
		if awaitAgreedLeader(t, nodes) != replica {
			onFollowers = append(onFollowers, name)
		}
	}

	adminCtx := tenant.WithTenantID(ctx, delegating)
	step("policy put", replicas[0].id)
	if _, err := policyNode.Services().CertEnrollment.PutDelegationPolicy(adminCtx, &service.DelegationPolicyRequest{
		Principal: principal, Scope: []string{string(permission.RolesList)}, TTL: time.Hour,
	}); err != nil {
		t.Fatalf("PutDelegationPolicy on node 1: %v", err)
	}
	_, csrPEM, err := certtest.NewCSR(principal)
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	mint := &sdk.MintDelegationRequest{TenantID: delegating, CSRPEM: csrPEM}
	step("mint", replicas[1].id)
	issued, err := mintNode.MintDelegation(ctx, mint)
	if err != nil {
		t.Fatalf("MintDelegation on node 2: %v", err)
	}
	block, _ := pem.Decode(issued.CertPEM)
	if block == nil {
		t.Fatal("MintDelegation returned no PEM certificate")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse the minted delegation: %v", err)
	}

	step("call", replicas[2].id)
	delegated, err := callNode.DelegatedContext(ctx, []*x509.Certificate{leaf})
	if err != nil {
		t.Fatalf("DelegatedContext on node 3: %v", err)
	}
	roles := callNode.Client().Roles()
	list := &transport.ListRolesRequest{TenantID: delegating}
	if _, err := roles.ListRoles(delegated, list); err != nil {
		t.Fatalf("ListRoles on node 3 in the delegating tenant: %v", err)
	}
	for _, id := range []string{other, tenantid.System} {
		_, err := roles.ListRoles(delegated, &transport.ListRolesRequest{TenantID: id})
		var denied *sdk.PermissionDeniedError
		if !errors.As(err, &denied) {
			t.Fatalf("ListRoles on node 3 in %s under a delegation from %s = %v (%T); want *sdk.PermissionDeniedError", id, delegating, err, err)
		}
	}

	if len(onFollowers) == 0 {
		t.Fatal("every step ran on the leader; want at least one on a follower")
	}

	if _, err := policyNode.Services().CertProv.RevokeCert(adminCtx, issued.Serial); err != nil {
		t.Fatalf("RevokeCert on node 1: %v", err)
	}
	if _, err := roles.ListRoles(delegated, list); !errors.Is(err, auth.ErrCertificateRevoked) {
		t.Fatalf("ListRoles on node 3 after the revocation = %v (%T); want auth.ErrCertificateRevoked", err, err)
	}

	if err := policyNode.Services().CertEnrollment.DeleteDelegationPolicy(adminCtx, delegating, principal); err != nil {
		t.Fatalf("DeleteDelegationPolicy on node 1: %v", err)
	}
	var notFound *sdk.DelegationPolicyNotFoundError
	if _, err := mintNode.MintDelegation(ctx, mint); !errors.As(err, &notFound) {
		t.Fatalf("MintDelegation on node 2 after the policy delete = %v (%T); want *sdk.DelegationPolicyNotFoundError", err, err)
	}
}

var errNotReplicatedYet = &pollRetryError{"replication has not caught up yet"}
var errStillStale = &pollRetryError{"still serving the evicted CA"}

type pollRetryError struct{ msg string }

func (e *pollRetryError) Error() string { return e.msg }

// pollUntilNoErr retries fn, ignoring its error and waiting
// clusterPollInterval between attempts, until it succeeds or ctx ends.
func pollUntilNoErr(t *testing.T, ctx context.Context, fn func() error) {
	t.Helper()
	for {
		if err := fn(); err == nil {
			return
		} else if ctx.Err() != nil {
			t.Fatalf("pollUntilNoErr: %v (ctx: %v)", err, ctx.Err())
		}
		select {
		case <-ctx.Done():
			t.Fatalf("pollUntilNoErr: context ended: %v", ctx.Err())
		case <-time.After(clusterPollInterval):
		}
	}
}
