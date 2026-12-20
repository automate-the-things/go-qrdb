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

package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// go-qrdb#517 review: the SDK node must hold first-boot to its own
// mtls_binding_policy and refuse to start with an existing admin locked out.
// These run the REAL first-boot over the REAL kvstore-backed user and role
// stores -- the checks read them, so a double would prove nothing.

func realStores(t *testing.T) (user.UserServicer, role.RoleServicer) {
	t.Helper()
	gen, err := dao.NewSnowflakeGenerator(1)
	require.NoError(t, err)
	store := kvstore.NewMemoryKVStore()
	users, err := user.NewStore(store, gen)
	require.NoError(t, err)
	roles, err := role.NewStore(store)
	require.NoError(t, err)
	return users, roles
}

// memTenants creates the system tenant and reports it on re-runs.
type memTenants struct{ created atomic.Bool }

func (m *memTenants) CreateTenant(_ context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if !m.created.CompareAndSwap(false, true) {
		return nil, tenant.ErrTenantAlreadyExists
	}
	return &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}, nil
}

// pemCA issues a real self-signed admin certificate.
type pemCA struct{ t *testing.T }

func (c pemCA) GenerateAdminCert(context.Context, string, string) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(c.t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "admin"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(c.t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), []byte("KEY"), nil
}

// storeBinder enrols through the canonical verb.
type storeBinder struct{ users user.UserServicer }

func (b storeBinder) BindAdminCert(ctx context.Context, _ string, userID uint64, thumbprint string) error {
	_, err := b.users.AddCertBinding(ctx, userID, thumbprint, 0)
	return err
}

func fbDeps(users user.UserServicer, roles role.RoleServicer) firstboot.Dependencies {
	return firstboot.Dependencies{
		Tenants: &memTenants{}, Users: users, Roles: roles,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestFirstBootUnderPolicy_RequiredWithABinderBootsAndVerifies(t *testing.T) {
	users, roles := realStores(t)
	deps := fbDeps(users, roles)
	deps.CA, deps.Binder = pemCA{t: t}, storeBinder{users: users}
	result, err := firstBootUnderPolicy(context.Background(), deps, auth.MTLSBindingRequired, users)
	require.NoError(t, err)
	assert.True(t, result.AdminCreated)
	assert.NotEmpty(t, result.AdminCertThumbprint)
}

// TestFirstBootUnderPolicy_VerdictReadFromTheNodesStore: the node judges the
// admin by the store its middleware authenticates against. A node store that
// cannot see a binding the embedder's adapter claims is a locked-out admin.
func TestFirstBootUnderPolicy_VerdictReadFromTheNodesStore(t *testing.T) {
	users, roles := realStores(t)
	nodeUsers, _ := realStores(t) // a different store: the admin is not in it
	deps := fbDeps(users, roles)
	deps.CA, deps.Binder = pemCA{t: t}, storeBinder{users: users}
	_, err := firstBootUnderPolicy(context.Background(), deps, auth.MTLSBindingRequired, nodeUsers)
	var refusal *firstboot.AdminCertBindingRequiredError
	require.True(t, errors.As(err, &refusal), "err = %v", err)
	assert.Equal(t, firstboot.AdminBindingMissing, refusal.Reason)
}

// flakyLookup fails transiently a few times, then answers from the store.
type flakyLookup struct {
	users    user.UserServicer
	failures atomic.Int32
}

func (f *flakyLookup) GetUserByUsername(ctx context.Context, tenantID, username string) (*user.User, error) {
	if f.failures.Add(-1) >= 0 {
		return nil, errors.New("raft: no leader")
	}
	return f.users.GetUserByUsername(ctx, tenantID, username)
}

func TestVerifyExistingAdminBinding(t *testing.T) {
	ctx := context.Background()
	t.Run("no admin yet is deferred to first boot", func(t *testing.T) {
		users, _ := realStores(t)
		assert.NoError(t, verifyExistingAdminBinding(ctx, users, time.Second))
	})
	t.Run("existing unbound admin refuses the start", func(t *testing.T) {
		users, roles := realStores(t)
		_, err := firstBootUnderPolicy(ctx, fbDeps(users, roles), auth.MTLSBindingEnrolled, users)
		require.NoError(t, err)
		err = verifyExistingAdminBinding(ctx, users, time.Second)
		var refusal *firstboot.AdminCertBindingRequiredError
		require.True(t, errors.As(err, &refusal), "err = %v", err)
		assert.Equal(t, firstboot.AdminBindingNone, refusal.Reason)
	})
	t.Run("existing bound admin starts", func(t *testing.T) {
		users, roles := realStores(t)
		deps := fbDeps(users, roles)
		deps.CA, deps.Binder = pemCA{t: t}, storeBinder{users: users}
		_, err := firstBootUnderPolicy(ctx, deps, auth.MTLSBindingEnrolled, users)
		require.NoError(t, err)
		assert.NoError(t, verifyExistingAdminBinding(ctx, users, time.Second))
	})
	t.Run("transient lookup failure is retried", func(t *testing.T) {
		users, _ := realStores(t)
		f := &flakyLookup{users: users}
		f.failures.Store(2)
		assert.NoError(t, verifyExistingAdminBinding(ctx, f, 5*time.Second))
	})
	t.Run("persistent lookup failure refuses the start", func(t *testing.T) {
		users, _ := realStores(t)
		f := &flakyLookup{users: users}
		f.failures.Store(1 << 20)
		err := verifyExistingAdminBinding(ctx, f, 100*time.Millisecond)
		var lookup *firstboot.AdminLookupError
		assert.True(t, errors.As(err, &lookup), "err = %v", err)
	})
	t.Run("nil store refuses the start", func(t *testing.T) {
		err := verifyExistingAdminBinding(ctx, nil, time.Second)
		var refusal *firstboot.AdminCertBindingRequiredError
		require.True(t, errors.As(err, &refusal), "err = %v", err)
		assert.Equal(t, firstboot.AdminBindingUnverifiable, refusal.Reason)
	})
}

// TestNodeFirstBoot_UsesTheWiredPolicy pins that Node.FirstBoot runs under
// the node's OWN configured policy rather than deps.MTLSBindingPolicy's zero
// value: a bare &Node{} has no svcNode, so n.UserService() -- the store
// firstBootUnderPolicy verifies the OUTCOME against -- is nil, and the
// verdict comes back AdminBindingUnverifiable. That is still proof the
// "required" check ran at all (under "enrolled" this verification is never
// reached), without standing up a full node just to exercise this seam; a
// node with a real UserService is exactly
// TestReconcileAwaitingAdminCredential_WatchStartsOnce, below.
func TestNodeFirstBoot_UsesTheWiredPolicy(t *testing.T) {
	n := &Node{}
	n.bindingPolicy.Store(int32(auth.MTLSBindingRequired))
	users, roles := realStores(t)
	_, err := n.FirstBoot(context.Background(), fbDeps(users, roles))
	var refusal *firstboot.AdminCertBindingRequiredError
	require.True(t, errors.As(err, &refusal), "err = %v", err)
	assert.Equal(t, firstboot.AdminBindingUnverifiable, refusal.Reason)
}

// A started node under the enrolled policy creates the admin on a fresh
// store and starts no admin-binding watch.
func TestNodeFirstBoot_StartedNodeReconciles(t *testing.T) {
	n := newBareStandaloneNode(t)
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))
	users, roles := realStores(t)
	result, err := n.FirstBoot(context.Background(), withSystemSO(t, fbDeps(users, roles)))
	if err != nil {
		t.Fatalf("FirstBoot: %v", err)
	}
	if !result.AdminCreated {
		t.Fatal("FirstBoot must create the admin on a fresh store")
	}
	if n.adminWatchStarted.Load() {
		t.Fatal("an enrolled-policy node must not start the admin-binding watch")
	}
}

// TestNodeFirstBoot_InitializeRefusalIsReturned: a refusal from
// firstboot.Initialize reaches the caller of either entry point typed, with
// no result.
func TestNodeFirstBoot_InitializeRefusalIsReturned(t *testing.T) {
	for name, boot := range map[string]func(*Node, firstboot.Dependencies) (*firstboot.Result, error){
		"FirstBoot": func(n *Node, deps firstboot.Dependencies) (*firstboot.Result, error) {
			return n.FirstBoot(context.Background(), deps)
		},
		"FirstBootWithCeremony": func(n *Node, deps firstboot.Dependencies) (*firstboot.Result, error) {
			return n.FirstBootWithCeremony(context.Background(), nil, nil, 0, deps)
		},
	} {
		t.Run(name, func(t *testing.T) {
			users, roles := realStores(t)
			deps := fbDeps(users, roles)
			deps.Tenants = nil
			result, err := boot(&Node{}, deps)
			var missing *firstboot.MissingTenantsError
			require.ErrorAs(t, err, &missing)
			assert.Nil(t, result, "a refused first boot returns no result")
		})
	}
}

// TestReconcileAwaitingAdminCredential_WatchStartsOnce: an unbound admin
// under "required" leaves the node awaiting with the admin watch armed, and a
// second reconcile keeps that one watch rather than arming another.
func TestReconcileAwaitingAdminCredential_WatchStartsOnce(t *testing.T) {
	n := newBareStandaloneNode(t)
	n.bindingPolicy.Store(int32(auth.MTLSBindingRequired))
	ctx := context.Background()
	svcs := n.Services()
	_, err := n.FirstBoot(ctx, withSystemSO(t, firstboot.Dependencies{
		Tenants: svcs.Tenant, Users: n.UserService(), Roles: svcs.Role, RoleResolver: svcs.Role,
		Logger: slog.New(slog.DiscardHandler),
	}))
	require.NoError(t, err)
	require.True(t, n.awaitingAdminCredentialProbe.AwaitingAdminCredential() && n.adminWatchStarted.Load(),
		"an unbound admin under \"required\" must leave the node awaiting, with the watch armed")
	n.reconcileAwaitingAdminCredential(ctx, n.UserService(), n.svcNode.Load().Watch)
	assert.True(t, n.awaitingAdminCredentialProbe.AwaitingAdminCredential() && n.adminWatchStarted.Load(),
		"a second reconcile must keep the node awaiting with its one watch")
}

// TestReconcileAwaitingAdminCredential_NoProbeIsANoOp: under a required
// binding policy, a node with no record watcher starts no admin-binding watch.
func TestReconcileAwaitingAdminCredential_NoProbeIsANoOp(t *testing.T) {
	n := &Node{}
	n.bindingPolicy.Store(int32(auth.MTLSBindingRequired))
	users, _ := realStores(t)
	n.reconcileAwaitingAdminCredential(context.Background(), users, nil)
	assert.False(t, n.adminWatchStarted.Load(), "a node with no probe must not start the admin-binding watch")
}

// go-qrdb#777: Node.FirstBoot holds a presented admin certificate to the
// trust domain the node's mTLS authenticator pins, so it never binds a
// certificate whose SPIFFE ID no login on this node would accept.
func TestNodeFirstBoot_PinsTheWiredTrustDomain(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	// The SPIFFE ID names the system tenant as its trust domain; the cluster
	// trust domain is not in it, so the wired domain is observable only where
	// the tenant rule compares the two.
	uris, err := auth.TenantPrincipalURIs("example.com", tenantid.System, spiffe.KindUser, "admin")
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(7),
		Subject: pkix.Name{CommonName: "admin", OrganizationalUnit: []string{tenantid.System}}, URIs: uris,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	boot := func(trustDomain string) error {
		n := &Node{}
		n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))
		n.spiffeTrustDomain.Store(&trustDomain)
		users, roles := realStores(t)
		deps := fbDeps(users, roles)
		deps.AdminCertPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		deps.AdminCertPool = pool
		_, bootErr := n.FirstBoot(context.Background(), deps)
		return bootErr
	}

	var tenantErr *auth.CertificateTenantError
	err = boot(tenantid.System)
	require.True(t, errors.As(err, &tenantErr), "a cluster trust domain that is the tenant's name must be refused: err = %v", err)
	require.ErrorIs(t, err, auth.ErrTenantIsClusterTrustDomain)
	err = boot("example.com")
	assert.False(t, errors.As(err, &tenantErr), "the pinned domain must pass the tenant rule: err = %v", err)
}

// lateRecordStore models a pending admin credential that lands after first
// boot resolved there was none: the first read finds nothing, later reads
// find the record, and the store refuses every write.
type lateRecordStore struct {
	reads, puts atomic.Int32
}

var _ firstboot.PendingAdminCertStore = (*lateRecordStore)(nil)

func (s *lateRecordStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errors.New("store is read-only")
}

func (s *lateRecordStore) Get(_ context.Context, key string) ([]byte, error) {
	if key != firstboot.PendingAdminCertKey {
		return nil, nil // only the admin's record arrives late
	}
	if s.reads.Add(1) == 1 {
		return nil, nil
	}
	return []byte("-----BEGIN CERTIFICATE-----"), nil
}

func (s *lateRecordStore) Put(context.Context, string, []byte) error {
	s.puts.Add(1)
	return errors.New("store is read-only")
}

func (s *lateRecordStore) Delete(context.Context, string) error {
	return errors.New("store is read-only")
}

// TestNodeFirstBootWithCeremony_ClearFailureIsNotFatal: the binding already
// stands, so failing to mark the pending record consumed is logged and the
// first boot still succeeds.
func TestNodeFirstBootWithCeremony_ClearFailureIsNotFatal(t *testing.T) {
	users, roles := realStores(t)
	store := &lateRecordStore{}
	n := &Node{}
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))

	result, err := n.FirstBootWithCeremony(context.Background(), store, nil, 0, fbDeps(users, roles))
	if err != nil || result == nil {
		t.Fatalf("FirstBootWithCeremony = %v, %v; want a result despite the clear failure", result, err)
	}
	if store.puts.Load() == 0 {
		t.Fatal("the clear never tried to mark the late record consumed")
	}
}

// withFIPS fixes the FIPS posture first boot reads, and the floor bound.
func withFIPS(t *testing.T, on bool, wait time.Duration) {
	t.Helper()
	oldFIPS, oldWait := fipsEnabled, floorWait
	fipsEnabled = func() bool { return on }
	floorWait = wait
	t.Cleanup(func() { fipsEnabled, floorWait = oldFIPS, oldWait })
}

// storedFloor reads the cluster isolation floor through n's tenant service.
func storedFloor(t *testing.T, n *Node) tenant.ClusterIsolationPolicy {
	t.Helper()
	// The node's built services, not Services(): a gated node withholds those
	// from callers until its release check admits it, and first boot reads
	// the floor before that.
	svcNode := n.svcNode.Load()
	require.NotNil(t, svcNode, "the node has no services")
	reader, ok := svcNode.Tenant.(tenant.ClusterIsolationPolicyReader)
	require.Truef(t, ok, "the node's tenant service %T cannot read the cluster floor", svcNode.Tenant)
	got, err := reader.ClusterIsolationPolicy(context.Background())
	require.NoError(t, err)
	return got
}

// floorGateHost is a local host whose features are the ones gate has
// activated, as a clustered host's are.
type floorGateHost struct {
	*backend.LocalBackend
	gate *featuregate.Gate
}

func (h floorGateHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	return h.gate.Enabled(shardID, f)
}

// unactivatedNode is a clustered-shaped node whose feature gate never
// starts: its tenant service is built by lifecycle.BuildServices on a host
// that reports the gate's (empty) activations.
func unactivatedNode(t *testing.T) *Node {
	t.Helper()
	return floorNode(t, &activationKV{})
}

// floorNode is a node whose tenant service writes through a host gated by
// the node's own (unstarted) feature gate over kv's activations.
func floorNode(t *testing.T, kv *activationKV) *Node {
	t.Helper()
	n := gatedNode(t, kv)
	local := backend.NewLocalBackend(engine.NewKVEngine(memory.NewStorage()))
	t.Cleanup(func() { _ = local.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	svcNode, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:     floorGateHost{LocalBackend: local, gate: n.featureGate},
		WatchHub: hub,
		DataDir:  t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svcNode.Stop(context.Background()) })
	n.svcNode.Store(svcNode)
	return n
}

// A standalone embedded node in FIPS mode is its whole cluster: first boot
// raises the floor to strict at once, before it writes.
func TestNode_FirstBoot_FIPSFloorStrictStandalone(t *testing.T) {
	withFIPS(t, true, 10*time.Second)
	n := newBareStandaloneNode(t)
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))
	users, roles := realStores(t)
	result, err := n.FirstBoot(context.Background(), withSystemSO(t, fbDeps(users, roles)))
	require.NoError(t, err)
	require.True(t, result.AdminCreated)
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, storedFloor(t, n))
}

// A Raft node starts its feature gate in the background; first boot waits
// for the isolation-floor features before it commits the strict floor.
func TestNode_FirstBoot_FIPSFloorWaitsForTheGate(t *testing.T) {
	withFIPS(t, true, 30*time.Second)
	var keys []string
	for _, f := range lifecycle.IsolationFloorFeatures() {
		keys = append(keys, featuregate.ActivationPrefix+string(f))
	}
	kv := &activationKV{keys: keys}
	n := floorNode(t, kv)
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))

	// The gate starts only once the system shard reports a leader, well
	// after first boot began: the floor step must wait for it.
	l := &leader{}
	n.startFeatureGate(l, kv)
	t.Cleanup(func() {
		n.bgCancel()
		require.NoError(t, n.stopFeatureGate())
	})
	time.AfterFunc(300*time.Millisecond, func() { l.known.Store(true) })

	users, roles := realStores(t)
	_, err := n.FirstBoot(context.Background(), withSystemSO(t, fbDeps(users, roles)))
	require.NoError(t, err)
	for _, f := range lifecycle.IsolationFloorFeatures() {
		require.Truef(t, n.featureGate.Activated(f), "first boot returned with %s inactive", f)
	}
	require.Equal(t, tenant.ClusterIsolationPolicyStrict, storedFloor(t, n))
}

// A FIPS floor not confirmed within the bound is the typed error, returned
// before first boot writes anything, from both entries.
func TestNode_FirstBoot_FIPSFloorUnconfirmedIsReturned(t *testing.T) {
	requireFloorUnconfirmed(t, func(n *Node, deps firstboot.Dependencies) (*firstboot.Result, error) {
		return n.FirstBoot(context.Background(), deps)
	})
}

// requireFloorUnconfirmed boots a FIPS node whose isolation-floor features
// never activate and requires boot to return the unconfirmed floor before
// any first-boot write.
func requireFloorUnconfirmed(t *testing.T, boot func(*Node, firstboot.Dependencies) (*firstboot.Result, error)) {
	t.Helper()
	withFIPS(t, true, 300*time.Millisecond)
	n := unactivatedNode(t)
	users, roles := realStores(t)
	deps := fbDeps(users, roles)
	tenants := &memTenants{}
	deps.Tenants = tenants

	result, err := boot(n, deps)
	var unconfirmed *lifecycle.IsolationFloorUnconfirmedError
	require.ErrorAs(t, err, &unconfirmed)
	require.Equal(t, string(tenant.ClusterIsolationPolicyStrict), unconfirmed.Want)
	var notActivated *featuregate.NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	require.Contains(t, notActivated.Missing, featuregate.GuardedWrites)
	assert.Nil(t, result)
	assert.False(t, tenants.created.Load(), "first boot wrote the system tenant before the floor was confirmed")
	require.Equal(t, tenant.ClusterIsolationPolicyOperatorAccess, storedFloor(t, n),
		"the floor moved with the isolation-floor features inactive")
}

// Outside FIPS mode the embedded node has no floor step: the floor stays at
// its unset default even where the features never activate.
func TestNode_FirstBoot_NonFIPSLeavesTheFloorUnset(t *testing.T) {
	withFIPS(t, false, 300*time.Millisecond)
	n := unactivatedNode(t)
	n.bindingPolicy.Store(int32(auth.MTLSBindingEnrolled))
	users, roles := realStores(t)
	_, err := n.FirstBoot(context.Background(), withSystemSO(t, fbDeps(users, roles)))
	require.NoError(t, err)
	require.Equal(t, tenant.ClusterIsolationPolicyOperatorAccess, storedFloor(t, n))
}
