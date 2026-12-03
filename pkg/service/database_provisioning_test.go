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

package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestProvisioningPermissions(t *testing.T) {
	cases := []struct {
		name      string
		backend   database.BackendType
		isolation tenant.IsolationType
		want      []permission.Permission
	}{
		{"shared pebble", database.BackendPebble, tenant.IsolationPrefix, nil},
		{"raft backend", database.BackendRaft, tenant.IsolationPrefix, []permission.Permission{permission.DatabasesCreateRaft}},
		{"volume tenant", database.BackendPebble, tenant.IsolationVolume, []permission.Permission{permission.DatabasesCreateVolume}},
		{"raft tenant", database.BackendMemory, tenant.IsolationRaft, []permission.Permission{permission.DatabasesCreateRaft}},
		{"raft backend, raft tenant", database.BackendRaft, tenant.IsolationRaft, []permission.Permission{permission.DatabasesCreateRaft}},
		{"raft backend, volume tenant", database.BackendRaft, tenant.IsolationVolume,
			[]permission.Permission{permission.DatabasesCreateRaft, permission.DatabasesCreateVolume}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := ProvisioningPermissions(database.DatabaseConfig{Backend: c.backend}, c.isolation)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("ProvisioningPermissions = %v, want %v", got, c.want)
			}
		})
	}
}

// provisionCreates is the inner database service: it records creates.
type provisionCreates struct {
	DatabaseServicer
	created []string
}

func (p *provisionCreates) CreateForTenant(_ context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	p.created = append(p.created, cfg.Name)
	return &database.DatabaseInfo{Name: cfg.Name}, nil
}

// provisionDeny refuses the listed permissions and records every decision.
type provisionDeny struct {
	deny  map[permission.Permission]bool
	asked []string
}

var errProvisionDenied = errors.New("denied")

func (d *provisionDeny) AuthorizeTenantTarget(_ context.Context, tenantID string, perm permission.Permission) error {
	d.asked = append(d.asked, tenantID+" "+string(perm))
	if d.deny[perm] {
		return errProvisionDenied
	}
	return nil
}

type provisionTenants struct {
	info *tenant.TenantInfo
	err  error
}

func (p provisionTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return p.info, p.err
}

func TestProvisioningAuthorizedDatabaseService_RefusesBeforeCreating(t *testing.T) {
	inner := &provisionCreates{}
	authz := &provisionDeny{deny: map[permission.Permission]bool{permission.DatabasesCreateVolume: true}}
	svc := NewProvisioningAuthorizedDatabaseService(inner, authz, provisionTenants{info: &tenant.TenantInfo{ID: "vol", IsolationType: tenant.IsolationVolume}}, nil)
	ctx := tenant.WithTenantID(context.Background(), "vol")

	_, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "db", Backend: database.BackendPebble})
	var pde *ProvisioningDeniedError
	if !errors.As(err, &pde) || pde.Permission != permission.DatabasesCreateVolume || !errors.Is(err, errProvisionDenied) {
		t.Fatalf("CreateForTenant = %v, want *ProvisioningDeniedError for databases:create_volume wrapping the refusal", err)
	}
	if !strings.Contains(err.Error(), "databases:create_volume") {
		t.Errorf("error %q does not name the permission", err)
	}
	if len(inner.created) != 0 {
		t.Fatalf("a refused create reached the service: %v", inner.created)
	}
	if _, err := svc.(DatabaseCredentialCreator).CreateForTenantWithCredentials(ctx, database.DatabaseConfig{Name: "db"}, seal.Credentials{}); !errors.As(err, &pde) {
		t.Fatalf("CreateForTenantWithCredentials = %v, want the same refusal", err)
	}
	if _, err := svc.(DatabaseCredentialCreator).CreateWithCredentials(ctx, database.DatabaseConfig{Name: "db"}, seal.Credentials{}); !errors.As(err, &pde) {
		t.Fatalf("CreateWithCredentials = %v, want the same refusal", err)
	}
}

func TestProvisioningAuthorizedDatabaseService_Passes(t *testing.T) {
	inner := &provisionCreates{}
	authz := &provisionDeny{}
	svc := NewProvisioningAuthorizedDatabaseService(inner, authz, provisionTenants{info: &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}}, nil)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	if _, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "plain", Backend: database.BackendPebble}); err != nil {
		t.Fatalf("ordinary create: %v", err)
	}
	if len(authz.asked) != 0 {
		t.Fatalf("an ordinary create asked %v", authz.asked)
	}
	if _, err := svc.(DatabaseCredentialCreator).CreateForTenantWithCredentials(ctx, database.DatabaseConfig{Name: "group", Backend: database.BackendRaft}, seal.Credentials{}); err != nil {
		t.Fatalf("granted raft create: %v", err)
	}
	if !reflect.DeepEqual(authz.asked, []string{"acme databases:create_raft"}) {
		t.Fatalf("asked %v, want the raft check against acme", authz.asked)
	}
	if !reflect.DeepEqual(inner.created, []string{"plain", "group"}) {
		t.Fatalf("created %v", inner.created)
	}
	// Without credentialed creation inner cannot take a credentialed create.
	var unsupported *CapabilityUnsupportedError
	if _, err := svc.(DatabaseCredentialCreator).CreateWithCredentials(ctx, database.DatabaseConfig{Name: "c"}, seal.Credentials{}); !errors.As(err, &unsupported) {
		t.Fatalf("CreateWithCredentials over a plain service = %v, want *CapabilityUnsupportedError", err)
	}
}

// TestProvisioningAuthorizedDatabaseService_ChecksResolvedDefaults pins that
// a create omitting its backend under a node raft default is authorized as
// the raft database the manager records: databases:create_raft is required.
func TestProvisioningAuthorizedDatabaseService_ChecksResolvedDefaults(t *testing.T) {
	resolve := func(cfg database.DatabaseConfig) database.DatabaseConfig {
		if cfg.Backend == "" {
			cfg.Backend = database.BackendRaft
		}
		return cfg
	}
	prefix := provisionTenants{info: &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}}
	ctx := tenant.WithTenantID(context.Background(), "acme")

	inner := &provisionCreates{}
	denied := &provisionDeny{deny: map[permission.Permission]bool{permission.DatabasesCreateRaft: true}}
	svc := NewProvisioningAuthorizedDatabaseService(inner, denied, prefix, resolve)
	_, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "dflt"})
	var refused *ProvisioningDeniedError
	if !errors.As(err, &refused) || refused.Permission != permission.DatabasesCreateRaft {
		t.Fatalf("defaulted raft create without databases:create_raft = %v, want *ProvisioningDeniedError for it", err)
	}
	if len(inner.created) != 0 {
		t.Fatalf("a refused create reached the service: %v", inner.created)
	}

	granted := &provisionDeny{}
	svc = NewProvisioningAuthorizedDatabaseService(inner, granted, prefix, resolve)
	if _, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "dflt"}); err != nil {
		t.Fatalf("defaulted raft create with databases:create_raft: %v", err)
	}
	if !reflect.DeepEqual(granted.asked, []string{"acme databases:create_raft"}) {
		t.Fatalf("asked %v, want the raft check against acme", granted.asked)
	}
	if !reflect.DeepEqual(inner.created, []string{"dflt"}) {
		t.Fatalf("created %v", inner.created)
	}
}

// TestDatabaseService_ResolveDefaults_AppliesTheManagersDefaults: the service
// resolves a create request against the defaults of the manager it creates
// through, so a provisioning check built on it sees the effective backend.
func TestDatabaseService_ResolveDefaults_AppliesTheManagersDefaults(t *testing.T) {
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir(),
		database.WithDefaults(database.Defaults{Backend: database.BackendRaft}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, ok := NewDatabaseService(mgr).(DatabaseDefaultsResolver)
	if !ok {
		t.Fatal("DatabaseService does not implement DatabaseDefaultsResolver")
	}
	if got := svc.ResolveDefaults(database.DatabaseConfig{Name: "a"}).Backend; got != database.BackendRaft {
		t.Fatalf("resolved backend = %q, want %q from the manager's defaults", got, database.BackendRaft)
	}
	if got := svc.ResolveDefaults(database.DatabaseConfig{Name: "a", Backend: database.BackendPebble}).Backend; got != database.BackendPebble {
		t.Fatalf("explicit backend resolved to %q, want %q", got, database.BackendPebble)
	}
}

// A tenant whose tier cannot be read is refused with the lookup's error: the
// tier decides what the create provisions.
func TestProvisioningAuthorizedDatabaseService_TenantLookupFailsClosed(t *testing.T) {
	inner := &provisionCreates{}
	lookupErr := &TenantNotFoundError{TenantID: "ghost"}
	svc := NewProvisioningAuthorizedDatabaseService(inner, &provisionDeny{}, provisionTenants{err: lookupErr}, nil)
	_, err := svc.CreateForTenant(tenant.WithTenantID(context.Background(), "ghost"), database.DatabaseConfig{Name: "db"})
	if !errors.Is(err, lookupErr) || len(inner.created) != 0 {
		t.Fatalf("CreateForTenant = %v (created %v), want the lookup's refusal", err, inner.created)
	}
	// The system tenant is never looked up; only the backend decides.
	if _, err := svc.CreateForTenant(context.Background(), database.DatabaseConfig{Name: "sys"}); err != nil {
		t.Fatalf("system create: %v", err)
	}
}

// provisionHolders is an inner service that also implements
// DatabaseHolderServicer, recording the database name every call received.
type provisionHolders struct {
	DatabaseServicer
	calls []string
}

func (p *provisionHolders) DatabaseBarrierOfficerRegister(_ context.Context, name string, _ *BarrierOfficerRegisterRequest) (*BarrierOfficerRegisterResult, error) {
	p.calls = append(p.calls, "register:"+name)
	return &BarrierOfficerRegisterResult{Role: "so"}, nil
}

func (p *provisionHolders) DatabaseBarrierOfficerList(_ context.Context, name string) ([]*BarrierOfficerStatus, error) {
	p.calls = append(p.calls, "list:"+name)
	return nil, nil
}

func (p *provisionHolders) DatabaseBarrierShamirInitialize(_ context.Context, name string, _ seal.FactorPolicy) (*ShamirInitInfo, error) {
	p.calls = append(p.calls, "init-shamir:"+name)
	return &ShamirInitInfo{}, nil
}

func (p *provisionHolders) DatabaseBarrierShareClaimBegin(_ context.Context, name, username, _ string) (*BarrierShareClaimChallenge, error) {
	p.calls = append(p.calls, "claim-begin:"+name+":"+username)
	return &BarrierShareClaimChallenge{}, nil
}

func (p *provisionHolders) DatabaseBarrierShareClaimComplete(_ context.Context, name, username, _ string, _ []byte, _ string) (*BarrierShareClaimResult, error) {
	p.calls = append(p.calls, "claim-complete:"+name+":"+username)
	return &BarrierShareClaimResult{}, nil
}

func (p *provisionHolders) DatabaseBarrierQuorumBegin(_ context.Context, name string, _ *QuorumBeginRequest) (*QuorumChallengeInfo, error) {
	p.calls = append(p.calls, "quorum-begin:"+name)
	return &QuorumChallengeInfo{}, nil
}

func (p *provisionHolders) DatabaseBarrierQuorumSubmit(_ context.Context, name string, _ *QuorumSubmitRequest) (*QuorumOutcomeInfo, error) {
	p.calls = append(p.calls, "quorum-submit:"+name)
	return &QuorumOutcomeInfo{}, nil
}

func (p *provisionHolders) DatabaseBarrierRekeyStart(_ context.Context, name string, _ int, _ seal.FactorPolicy) (*QuorumRoundInfo, error) {
	p.calls = append(p.calls, "rekey:"+name)
	return &QuorumRoundInfo{}, nil
}

func (p *provisionHolders) DatabaseBarrierOfficerRevoke(_ context.Context, name, username string, _ int) (*QuorumRoundInfo, error) {
	p.calls = append(p.calls, "revoke:"+name+":"+username)
	return &QuorumRoundInfo{}, nil
}

func (p *provisionHolders) DatabaseBarrierOfficerUnenrol(_ context.Context, name, username string) error {
	p.calls = append(p.calls, "unenrol:"+name+":"+username)
	return nil
}

// TestProvisioningAuthorizedDatabaseService_HolderMethods_Unsupported proves
// every DatabaseHolderServicer method the wrapper declares refuses with
// *CapabilityUnsupportedError, not a type-assertion panic or a silent
// 501, when inner does not implement database share-holder custody -- the
// gap go-qrdb found in the production composition: NewProvisioningAuthorizedDatabaseService
// embeds the DatabaseServicer INTERFACE, which only promotes DatabaseServicer's
// own methods, not any additive interface (DatabaseHolderServicer included)
// the underlying *DatabaseService also happens to implement.
func TestProvisioningAuthorizedDatabaseService_HolderMethods_Unsupported(t *testing.T) {
	inner := &provisionCreates{}
	svc := NewProvisioningAuthorizedDatabaseService(inner, &provisionDeny{}, provisionTenants{}, nil)
	hs, ok := svc.(DatabaseHolderServicer)
	if !ok {
		t.Fatalf("NewProvisioningAuthorizedDatabaseService does not implement DatabaseHolderServicer")
	}
	ctx := context.Background()

	cases := map[string]func() error{
		"register": func() error {
			_, err := hs.DatabaseBarrierOfficerRegister(ctx, "db", &BarrierOfficerRegisterRequest{})
			return err
		},
		"list":        func() error { _, err := hs.DatabaseBarrierOfficerList(ctx, "db"); return err },
		"init-shamir": func() error { _, err := hs.DatabaseBarrierShamirInitialize(ctx, "db", ""); return err },
		"claim-begin": func() error { _, err := hs.DatabaseBarrierShareClaimBegin(ctx, "db", "alice", ""); return err },
		"claim-complete": func() error {
			_, err := hs.DatabaseBarrierShareClaimComplete(ctx, "db", "alice", "nonce", nil, "")
			return err
		},
		"quorum-begin":  func() error { _, err := hs.DatabaseBarrierQuorumBegin(ctx, "db", &QuorumBeginRequest{}); return err },
		"quorum-submit": func() error { _, err := hs.DatabaseBarrierQuorumSubmit(ctx, "db", &QuorumSubmitRequest{}); return err },
		"rekey":         func() error { _, err := hs.DatabaseBarrierRekeyStart(ctx, "db", 2, ""); return err },
		"revoke":        func() error { _, err := hs.DatabaseBarrierOfficerRevoke(ctx, "db", "alice", 2); return err },
		"unenrol":       func() error { return hs.DatabaseBarrierOfficerUnenrol(ctx, "db", "alice") },
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			var unsupported *CapabilityUnsupportedError
			if err := call(); !errors.As(err, &unsupported) {
				t.Fatalf("%s over a plain service = %v, want *CapabilityUnsupportedError", name, err)
			}
		})
	}
}

// TestProvisioningAuthorizedDatabaseService_HolderMethods_Delegate proves
// every DatabaseHolderServicer method is a pure passthrough to inner when
// inner supports database share-holder custody: no provisioning-permission
// check runs (authz.asked stays empty), and inner actually receives the call.
func TestProvisioningAuthorizedDatabaseService_HolderMethods_Delegate(t *testing.T) {
	inner := &provisionHolders{}
	authz := &provisionDeny{}
	svc := NewProvisioningAuthorizedDatabaseService(inner, authz, provisionTenants{}, nil)
	hs, ok := svc.(DatabaseHolderServicer)
	if !ok {
		t.Fatalf("NewProvisioningAuthorizedDatabaseService does not implement DatabaseHolderServicer")
	}
	ctx := context.Background()

	if _, err := hs.DatabaseBarrierOfficerRegister(ctx, "vault", &BarrierOfficerRegisterRequest{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, err := hs.DatabaseBarrierOfficerList(ctx, "vault"); err != nil {
		t.Fatalf("list: %v", err)
	}
	if _, err := hs.DatabaseBarrierShamirInitialize(ctx, "vault", ""); err != nil {
		t.Fatalf("init-shamir: %v", err)
	}
	if _, err := hs.DatabaseBarrierShareClaimBegin(ctx, "vault", "alice", ""); err != nil {
		t.Fatalf("claim-begin: %v", err)
	}
	if _, err := hs.DatabaseBarrierShareClaimComplete(ctx, "vault", "alice", "nonce", nil, ""); err != nil {
		t.Fatalf("claim-complete: %v", err)
	}
	if _, err := hs.DatabaseBarrierQuorumBegin(ctx, "vault", &QuorumBeginRequest{}); err != nil {
		t.Fatalf("quorum-begin: %v", err)
	}
	if _, err := hs.DatabaseBarrierQuorumSubmit(ctx, "vault", &QuorumSubmitRequest{}); err != nil {
		t.Fatalf("quorum-submit: %v", err)
	}
	if _, err := hs.DatabaseBarrierRekeyStart(ctx, "vault", 2, ""); err != nil {
		t.Fatalf("rekey: %v", err)
	}
	if _, err := hs.DatabaseBarrierOfficerRevoke(ctx, "vault", "alice", 2); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := hs.DatabaseBarrierOfficerUnenrol(ctx, "vault", "alice"); err != nil {
		t.Fatalf("unenrol: %v", err)
	}

	want := []string{
		"register:vault", "list:vault", "init-shamir:vault", "claim-begin:vault:alice",
		"claim-complete:vault:alice", "quorum-begin:vault", "quorum-submit:vault",
		"rekey:vault", "revoke:vault:alice", "unenrol:vault:alice",
	}
	if !reflect.DeepEqual(inner.calls, want) {
		t.Fatalf("inner.calls = %v, want %v", inner.calls, want)
	}
	if len(authz.asked) != 0 {
		t.Fatalf("holder methods asked a provisioning permission: %v", authz.asked)
	}
}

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

// captureDistributor is a test KeyDistributor that records every
// DistributeTenantKey call for assertion.
type captureDistributor struct {
	calls []captureDistributorCall
}

type captureDistributorCall struct {
	plan          *placement.Placement
	leaderBarrier *seal.StorageBarrier
	selfNodeID    string
}

func (c *captureDistributor) DistributeTenantKey(
	_ context.Context,
	p *placement.Placement,
	lb *seal.StorageBarrier,
	nodeID string,
) error {
	c.calls = append(c.calls, captureDistributorCall{
		plan:          p,
		leaderBarrier: lb,
		selfNodeID:    nodeID,
	})
	return nil
}

// fakeTenantBarrierLookup implements TenantBarrierLookup using a
// pre-constructed *seal.TenantBarrier.
type fakeTenantBarrierLookup struct {
	tb *seal.TenantBarrier
}

func (f *fakeTenantBarrierLookup) GetTenant(_ string) (*seal.TenantBarrier, error) {
	return f.tb, nil
}

// newTestTenantBarrier creates a minimal *seal.TenantBarrier backed by an in-memory
// storage backend. It is not initialized/unsealed — the captureDistributor does
// not actually use the barrier's crypto; it only records that it received the value.
func newTestTenantBarrier(t *testing.T, tenantID string) *seal.TenantBarrier {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	tb, err := seal.NewTenantBarrier(tenantID, logger, seal.NewMemoryBackend(), seal.BarrierConfig{}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}
	return tb
}

// newDistributorDatabaseService builds a DatabaseService for an IsolationRaft
// tenant with placement + distributor wired in.
func newDistributorDatabaseService(
	t *testing.T,
	tenantInfo *tenant.TenantInfo,
	dist KeyDistributor,
	lookup TenantBarrierLookup,
	localNodeID string,
	nodes []placement.NodeLoad,
) (DatabaseServicer, *placement.Store) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	store, err := placement.NewStore(newMemPlacementKV())
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	scheduler, err := placement.NewScheduler(&staticTopology{nodes: nodes})
	if err != nil {
		t.Fatalf("placement.NewScheduler: %v", err)
	}

	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
	svc := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: tenantInfo}),
		WithQuotaChecker(newReplicaQuotaChecker(t, f)),
		WithQuotaUsageRecorder(f),
		WithPlacementStore(store),
		WithPlacementScheduler(scheduler),
		WithDatabaseLogger(logger),
		WithKeyDistributor(dist),
		WithBarrierLookup(lookup),
		WithLocalNodeID(localNodeID),
	)
	return svc, store
}

// TestCreateForTenant_DistributorCalledOnPlacement verifies that when a
// dedicated-raft database is created and placement succeeds the KeyDistributor
// is called with the computed Placement, the leader's StorageBarrier and the
// local node ID.
func TestCreateForTenant_DistributorCalledOnPlacement(t *testing.T) {
	t.Parallel()

	dist := &captureDistributor{}
	tb := newTestTenantBarrier(t, "rt")
	lookup := &fakeTenantBarrierLookup{tb: tb}
	localNode := "node1:63001"

	raftInfo := &tenant.TenantInfo{
		ID:            "rt",
		IsolationType: tenant.IsolationRaft,
	}
	svc, _ := newDistributorDatabaseService(t, raftInfo, dist, lookup, localNode,
		healthyNodes("node1", "node2", "node3"))

	ctx := tenant.WithTenantID(context.Background(), "rt")
	cfg := raftDefaultDBConfig("payments")
	cfg.Replicas = 3

	info, err := svc.CreateForTenant(ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	if len(dist.calls) != 1 {
		t.Fatalf("DistributeTenantKey called %d times, want 1", len(dist.calls))
	}
	call := dist.calls[0]
	if call.plan == nil {
		t.Fatal("plan must not be nil")
	}
	if call.plan.ShardID != info.ShardID {
		t.Errorf("plan.ShardID = %d, want %d", call.plan.ShardID, info.ShardID)
	}
	if call.plan.TenantID != "rt" {
		t.Errorf("plan.TenantID = %q, want %q", call.plan.TenantID, "rt")
	}
	if call.leaderBarrier != tb.Barrier() {
		t.Errorf("leaderBarrier not the expected *StorageBarrier from TenantBarrier.Barrier()")
	}
	if call.selfNodeID != localNode {
		t.Errorf("selfNodeID = %q, want %q", call.selfNodeID, localNode)
	}
}

// TestCreateForTenant_PlatformCustodySkipsDistribution verifies that a
// platform-custody (BarrierAutoUnseal) tenant's database create never ships a
// key: every replica self-initializes its own barrier under its own key, so
// there is nothing to deliver.
func TestCreateForTenant_PlatformCustodySkipsDistribution(t *testing.T) {
	t.Parallel()

	dist := &captureDistributor{}
	tb := newTestTenantBarrier(t, "platform-rt")
	lookup := &fakeTenantBarrierLookup{tb: tb}

	raftInfo := &tenant.TenantInfo{
		ID:                "platform-rt",
		IsolationType:     tenant.IsolationRaft,
		BarrierAutoUnseal: true,
	}
	svc, _ := newDistributorDatabaseService(t, raftInfo, dist, lookup, "leader:63001",
		healthyNodes("leader", "follower1"))

	ctx := tenant.WithTenantID(context.Background(), "platform-rt")
	cfg := raftDefaultDBConfig("orders")
	cfg.Replicas = 2
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	if len(dist.calls) != 0 {
		t.Fatalf("DistributeTenantKey called %d times for a platform-custody tenant, want 0", len(dist.calls))
	}
}

// TestCreateForTenant_DistributorSkippedWithoutPrerequisites verifies that
// when the distributor, lookup, or localNodeID is absent the create succeeds
// without calling DistributeTenantKey.
func TestCreateForTenant_DistributorSkippedWithoutPrerequisites(t *testing.T) {
	t.Parallel()

	raftInfo := &tenant.TenantInfo{
		ID:            "rt",
		IsolationType: tenant.IsolationRaft,
	}

	t.Run("no distributor", func(t *testing.T) {
		t.Parallel()
		// No distributor wired → succeeds, nothing called.
		dist := &captureDistributor{}
		tb := newTestTenantBarrier(t, "rt")
		lookup := &fakeTenantBarrierLookup{tb: tb}
		// Build service WITHOUT WithKeyDistributor.
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
		mgr := claimingManager(t, logger, t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		store, _ := placement.NewStore(newMemPlacementKV())
		scheduler, _ := placement.NewScheduler(&staticTopology{nodes: healthyNodes("n1", "n2")})
		f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
		svc := NewDatabaseService(mgr,
			WithEntitlementChecker(&mockEntitlementChecker{}),
			WithTenantInfoLookup(&fakeTenantInfoLookup{info: raftInfo}),
			WithQuotaChecker(newReplicaQuotaChecker(t, f)),
			WithQuotaUsageRecorder(f),
			WithPlacementStore(store),
			WithPlacementScheduler(scheduler),
			WithDatabaseLogger(logger),
			// NO WithKeyDistributor
			WithBarrierLookup(lookup),
			WithLocalNodeID("n1:63001"),
		)
		ctx := tenant.WithTenantID(context.Background(), "rt")
		if _, err := svc.CreateForTenant(ctx, raftDefaultDBConfig("db1")); err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
		if len(dist.calls) != 0 {
			t.Errorf("expected 0 distributor calls, got %d", len(dist.calls))
		}
	})

	t.Run("no local node ID", func(t *testing.T) {
		t.Parallel()
		dist := &captureDistributor{}
		tb := newTestTenantBarrier(t, "rt")
		lookup := &fakeTenantBarrierLookup{tb: tb}
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
		mgr := claimingManager(t, logger, t.TempDir())
		t.Cleanup(func() { _ = mgr.Close() })
		store, _ := placement.NewStore(newMemPlacementKV())
		scheduler, _ := placement.NewScheduler(&staticTopology{nodes: healthyNodes("n1")})
		f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
		svc := NewDatabaseService(mgr,
			WithEntitlementChecker(&mockEntitlementChecker{}),
			WithTenantInfoLookup(&fakeTenantInfoLookup{info: raftInfo}),
			WithQuotaChecker(newReplicaQuotaChecker(t, f)),
			WithQuotaUsageRecorder(f),
			WithPlacementStore(store),
			WithPlacementScheduler(scheduler),
			WithDatabaseLogger(logger),
			WithKeyDistributor(dist),
			WithBarrierLookup(lookup),
			// NO WithLocalNodeID
		)
		ctx := tenant.WithTenantID(context.Background(), "rt")
		if _, err := svc.CreateForTenant(ctx, raftDefaultDBConfig("db2")); err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
		if len(dist.calls) != 0 {
			t.Errorf("expected 0 distributor calls, got %d", len(dist.calls))
		}
	})
}

// TestSetDistributor_PostConstruction verifies that SetDistributor successfully
// injects the distributor, lookup, and nodeID after construction, and that a
// subsequent CreateForTenant calls the distributor.
func TestSetDistributor_PostConstruction(t *testing.T) {
	t.Parallel()

	raftInfo := &tenant.TenantInfo{
		ID:            "rt",
		IsolationType: tenant.IsolationRaft,
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	store, _ := placement.NewStore(newMemPlacementKV())
	scheduler, _ := placement.NewScheduler(&staticTopology{nodes: healthyNodes("n1", "n2")})
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}

	// Construct service WITHOUT distributor.
	svcI := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: raftInfo}),
		WithQuotaChecker(newReplicaQuotaChecker(t, f)),
		WithQuotaUsageRecorder(f),
		WithPlacementStore(store),
		WithPlacementScheduler(scheduler),
		WithDatabaseLogger(logger),
	)

	// Inject via SetDistributor.
	svc, ok := svcI.(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService must return *DatabaseService")
	}
	dist := &captureDistributor{}
	tb := newTestTenantBarrier(t, "rt")
	svc.SetDistributor(dist, &fakeTenantBarrierLookup{tb: tb}, "n1:63001")

	ctx := tenant.WithTenantID(context.Background(), "rt")
	if _, err := svcI.CreateForTenant(ctx, raftDefaultDBConfig("payments")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if len(dist.calls) != 1 {
		t.Fatalf("DistributeTenantKey called %d times, want 1", len(dist.calls))
	}
	if dist.calls[0].selfNodeID != "n1:63001" {
		t.Errorf("selfNodeID = %q, want %q", dist.calls[0].selfNodeID, "n1:63001")
	}
}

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

// policyView is a database's MVCC view as the registry hands it out, holding
// its compaction policy as the namespaced view does.
type policyView struct {
	MVCCKVServicer
	policy    *compaction.Policy
	noHistory bool
	readErr   error
	// stranded makes the read wait as a ReadIndex on a shard still electing
	// its leader does: until ctx ends, then quicraft's own error for it.
	stranded bool
}

func (v *policyView) KeepsRevisionHistory() bool { return !v.noHistory }

func (v *policyView) CompactionPolicy(ctx context.Context) (*compaction.Policy, error) {
	if v.stranded {
		<-ctx.Done()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, quicraft.ErrTimeout
		}
		return nil, quicraft.ErrCanceled
	}
	return v.policy, v.readErr
}

func (v *policyView) SetCompactionPolicy(_ context.Context, p *compaction.Policy) error {
	v.policy = p.Normalized()
	return nil
}

// policyRegistry resolves (tenant, db) to its policyView; any other pair is
// refused as the real registry refuses another tenant's database.
type policyRegistry struct {
	Registry
	views map[string]*policyView
}

func (r *policyRegistry) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if v, ok := r.views[tenantID+"/"+db]; ok {
		return v, nil
	}
	return nil, &database.NotFoundError{Name: db}
}

func newCompactionDatabaseService(t *testing.T) (*DatabaseService, *policyRegistry, *database.Manager) {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	for _, cfg := range []database.DatabaseConfig{
		{Name: "acme-db", TenantID: "acme", Backend: database.BackendMemory},
		{Name: "sys-db", Backend: database.BackendMemory},
	} {
		if _, err := mgr.Create(cfg); err != nil {
			t.Fatal(err)
		}
	}
	reg := &policyRegistry{views: map[string]*policyView{
		"acme/acme-db":              {},
		tenantid.System + "/sys-db": {},
	}}
	svc := NewDatabaseService(mgr).(*DatabaseService)
	svc.SetCompactionPolicies(NewCompactionPolicies(reg))
	return svc, reg, mgr
}

// UpdateCompactionForTenant confines every caller -- the system tenant
// included -- to its own databases, writes the policy through the database's
// own view, and reports it back; a Get reports it from the same place.
func TestDatabaseService_UpdateCompactionForTenant(t *testing.T) {
	svc, reg, _ := newCompactionDatabaseService(t)
	policy := &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 2}
	acme := tenant.WithTenantID(context.Background(), "acme")
	system := tenant.WithTenantID(context.Background(), tenantid.System)

	info, err := svc.UpdateCompactionForTenant(acme, "acme-db", policy)
	if err != nil || info.Compaction == nil || info.Compaction.RetainRevisions != 2 {
		t.Fatalf("acme on its own database = %+v, %v", info, err)
	}
	if reg.views["acme/acme-db"].policy == nil {
		t.Fatal("the policy was not written through the database's view")
	}
	if info, err = svc.GetForTenant(acme, "acme-db"); err != nil || info.Compaction == nil {
		t.Fatalf("GetForTenant reports %+v, %v", info, err)
	}
	if info, err = svc.UpdateCompactionForTenant(system, "sys-db", policy); err != nil || info.Compaction == nil {
		t.Fatalf("system on its own database = %+v, %v", info, err)
	}

	var nf *database.NotFoundError
	if _, err := svc.UpdateCompactionForTenant(system, "acme-db", nil); !errors.As(err, &nf) {
		t.Fatalf("system on acme's database = %v, want NotFoundError", err)
	}
	if _, err := svc.UpdateCompactionForTenant(acme, "sys-db", nil); !errors.As(err, &nf) {
		t.Fatalf("acme on the system tenant's database = %v, want NotFoundError", err)
	}
	if reg.views["acme/acme-db"].policy == nil {
		t.Fatal("a refused caller cleared acme's policy")
	}

	if info, err = svc.UpdateCompactionForTenant(acme, "acme-db", nil); err != nil || info.Compaction != nil {
		t.Fatalf("turning the policy off = %+v, %v", info, err)
	}
}

// An invalid policy writes nothing; a service with no port, or a database
// whose store keeps no MVCC history, refuses rather than storing a policy
// anywhere node-local.
func TestDatabaseService_UpdateCompactionForTenant_Refusals(t *testing.T) {
	svc, reg, mgr := newCompactionDatabaseService(t)
	acme := tenant.WithTenantID(context.Background(), "acme")

	var invalid *compaction.InvalidPolicyError
	if _, err := svc.UpdateCompactionForTenant(acme, "acme-db", &compaction.Policy{Mode: compaction.Revision}); !errors.As(err, &invalid) {
		t.Fatalf("an invalid policy = %v", err)
	}
	if reg.views["acme/acme-db"].policy != nil {
		t.Fatal("an invalid policy was written")
	}

	reg.views["acme/acme-db"].noHistory = true
	var unavailable *CompactionPolicyUnavailableError
	if _, err := svc.UpdateCompactionForTenant(acme, "acme-db", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 1}); !errors.As(err, &unavailable) {
		t.Fatalf("a store without history = %v", err)
	}
	if info, err := svc.GetForTenant(acme, "acme-db"); err != nil || info.Compaction != nil {
		t.Fatalf("GetForTenant on a store without history = %+v, %v", info, err)
	}

	bare := NewDatabaseService(mgr)
	if _, err := bare.UpdateCompactionForTenant(acme, "acme-db", nil); !errors.As(err, &unavailable) {
		t.Fatalf("a service with no port = %v", err)
	}
}

// GetForTenant reports the policy from the database's store. A store that
// cannot be read -- a degraded raft database -- does not fail the call: the
// rest of the database's information is still reported, with the policy
// marked unavailable rather than reported as off. A sealed database's views
// are refused by design, so its policy is not reported while it is sealed.
func TestDatabaseService_GetForTenant_ReportsThePolicy(t *testing.T) {
	svc, reg, mgr := newCompactionDatabaseService(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	reg.views["acme/acme-db"].readErr = errors.New("unavailable")
	info, err := svc.GetForTenant(acme, "acme-db")
	if err != nil {
		t.Fatalf("an unreadable store failed the whole call: %v", err)
	}
	if info.Name != "acme-db" || info.Compaction != nil || !info.CompactionUnavailable {
		t.Fatalf("info = %+v; want the database reported with its policy unavailable", info)
	}

	// An update that committed is reported as done, with the same marker.
	reg.views["acme/acme-db"].readErr = nil
	if _, err := svc.UpdateCompactionForTenant(acme, "acme-db", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 2}); err != nil {
		t.Fatalf("UpdateCompactionForTenant: %v", err)
	}
	reg.views["acme/acme-db"].readErr = errors.New("unavailable")
	if _, err := svc.UpdateCompactionForTenant(acme, "acme-db", &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 3}); err != nil {
		t.Fatalf("a committed update reported a failure because the read-back failed: %v", err)
	}

	reg.views["acme/acme-db"].readErr = nil
	if info, err := svc.GetForTenant(acme, "acme-db"); err != nil || info.CompactionUnavailable || info.Compaction == nil {
		t.Fatalf("a readable store = %+v, %v; want the policy and no marker", info, err)
	}

	db, _ := mgr.Get("acme-db")
	db.SetStatus(database.StatusSealed)
	if info, err := svc.GetForTenant(acme, "acme-db"); err != nil || info.Compaction != nil {
		t.Fatalf("a sealed database = %+v, %v", info, err)
	}
}

// TestDatabaseService_GetForTenant_BoundsAStrandedPolicyRead covers a raft
// database just created, whose own shard is still electing its leader: the
// compaction-policy read waits as a ReadIndex does, and the request's ctx has
// no deadline. The call must answer with the policy reported unavailable at
// the bound, not wait for as long as its caller's ctx lives.
func TestDatabaseService_GetForTenant_BoundsAStrandedPolicyRead(t *testing.T) {
	svc, reg, _ := newCompactionDatabaseService(t)
	svc.infoReadBound = 20 * time.Millisecond
	reg.views["acme/acme-db"].stranded = true
	ctx, cancel := context.WithCancel(tenant.WithTenantID(context.Background(), "acme"))
	defer cancel()

	type result struct {
		info *database.DatabaseInfo
		err  error
	}
	done := make(chan result, 1)
	go func() {
		info, err := svc.GetForTenant(ctx, "acme-db")
		done <- result{info, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("GetForTenant: %v; want the database with its policy unavailable", r.err)
		}
		if r.info.Name != "acme-db" || r.info.Compaction != nil || !r.info.CompactionUnavailable {
			t.Fatalf("info = %+v; want the database reported with its policy unavailable", r.info)
		}
	case <-time.After(5 * time.Second):
		// Cancelling ends the stranded read, so the goroutine does not leak.
		cancel()
		<-done
		t.Fatal("GetForTenant waited on the stranded policy read past its bound")
	}
}

// TestDatabaseService_BoundedInfoRead covers the bound itself: the field when
// set, the default when it is not, and a caller's shorter deadline kept.
func TestDatabaseService_BoundedInfoRead(t *testing.T) {
	for name, tc := range map[string]struct {
		field  time.Duration
		parent time.Duration
		want   time.Duration
	}{
		"field":          {field: time.Minute, want: time.Minute},
		"unset":          {want: defaultInfoReadBound},
		"shorter caller": {field: time.Hour, parent: time.Second, want: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			parent := context.Background()
			if tc.parent > 0 {
				var cancel context.CancelFunc
				parent, cancel = context.WithTimeout(parent, tc.parent)
				defer cancel()
			}
			s := &DatabaseService{infoReadBound: tc.field}
			start := time.Now()
			ctx, cancel := s.boundedInfoRead(parent)
			defer cancel()
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("no deadline")
			}
			if got := deadline.Sub(start); got > tc.want+time.Second || got < tc.want-time.Second {
				t.Fatalf("deadline in %v; want about %v", got, tc.want)
			}
		})
	}
}

// newDefaultsDatabaseService returns a tenant-scoped database service whose
// manager carries the node database_defaults d.
func newDefaultsDatabaseService(t *testing.T, d database.Defaults, info *tenant.TenantInfo, ent *mockEntitlementChecker, f *fakeReplicaQuota) DatabaseServicer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(d))
	mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = mgr.Close() })
	return NewDatabaseService(mgr,
		WithEntitlementChecker(ent),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: info}),
		WithQuotaChecker(newReplicaQuotaChecker(t, f)),
		WithQuotaUsageRecorder(f),
	)
}

// TestCreateForTenant_Defaults_ReplicasBeforeNormalisation pins that a raft
// create omitting its replicas records and meters database_defaults.replicas,
// not the single replica the service substitutes for an unset count.
func TestCreateForTenant_Defaults_ReplicasBeforeNormalisation(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 10}}
	svc := newDefaultsDatabaseService(t, database.Defaults{Replicas: 3}, raftTenant(t), &mockEntitlementChecker{}, f)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	got, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "rf", Backend: database.BackendRaft})
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if got.Replicas != 3 {
		t.Errorf("persisted Replicas = %d, want 3 (database_defaults.replicas)", got.Replicas)
	}
	if f.incTotal != 3 {
		t.Errorf("total-replica increment = %d, want 3", f.incTotal)
	}
}

// TestCreateForTenant_Defaults_RaftBackendEntitled pins that a create
// omitting its backend under a node raft default passes the raft
// entitlement check: a plan without the raft tier refuses it.
func TestCreateForTenant_Defaults_RaftBackendEntitled(t *testing.T) {
	errNoRaft := errors.New("plan has no raft tier")
	ent := &mockEntitlementChecker{isolationFn: func(_ context.Context, _, mode string) error {
		if mode == quota.IsolationModeRaft {
			return errNoRaft
		}
		return nil
	}}
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 3, MaxTotalReplicas: 10}}
	d := database.Defaults{Backend: database.BackendRaft, RaftClusterMode: database.RaftLocal}
	prefix := &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}
	svc := newDefaultsDatabaseService(t, d, prefix, ent, f)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	if _, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "dflt"}); !errors.Is(err, errNoRaft) {
		t.Fatalf("defaulted raft create without the raft tier = %v, want the entitlement refusal", err)
	}
	if f.incTotal != 0 {
		t.Fatalf("a refused create reserved %d replicas", f.incTotal)
	}
}

// newSystemDefaultsDatabaseService returns a system-scope database service
// whose manager carries the node database_defaults d.
func newSystemDefaultsDatabaseService(t *testing.T, d database.Defaults) DatabaseServicer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(d))
	mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = mgr.Close() })
	return NewDatabaseService(mgr)
}

// TestCreate_Defaults_RaftTopologyResolvedFirst pins that the raft topology
// is validated on the config the manager records, on both the tenant and the
// system create path: a defaulted distributed cluster mode needs placement,
// an omitted backend under a raft default still meets the explicit cluster
// mode none refusal, and the cluster mode none the defaults fall back to when
// nothing names one passes.
func TestCreate_Defaults_RaftTopologyResolvedFirst(t *testing.T) {
	raftDefault := database.Defaults{Backend: database.BackendRaft}
	distributed := database.Defaults{Backend: database.BackendRaft, RaftClusterMode: database.RaftDistributed}
	prefix := &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}
	paths := []struct {
		name   string
		create func(t *testing.T, d database.Defaults, cfg database.DatabaseConfig) (*database.DatabaseInfo, error)
	}{
		{"tenant", func(t *testing.T, d database.Defaults, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
			f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 3, MaxTotalReplicas: 10}}
			svc := newDefaultsDatabaseService(t, d, prefix, &mockEntitlementChecker{}, f)
			return svc.CreateForTenant(tenant.WithTenantID(context.Background(), "acme"), cfg)
		}},
		{"system", func(t *testing.T, d database.Defaults, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
			return newSystemDefaultsDatabaseService(t, d).Create(cfg)
		}},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			_, err := p.create(t, distributed, database.DatabaseConfig{Name: "dist"})
			var rdu *RaftDistributedUnavailableError
			if !errors.As(err, &rdu) {
				t.Fatalf("defaulted distributed create without placement = %v, want *RaftDistributedUnavailableError", err)
			}

			_, err = p.create(t, raftDefault, database.DatabaseConfig{
				Name: "none", Raft: &database.DatabaseRaftConfig{ClusterMode: database.RaftNone},
			})
			var irt *InvalidRaftTopologyError
			if !errors.As(err, &irt) {
				t.Fatalf("defaulted raft backend naming cluster mode none = %v, want *InvalidRaftTopologyError", err)
			}

			info, err := p.create(t, raftDefault, database.DatabaseConfig{Name: "fallback"})
			if err != nil {
				t.Fatalf("defaulted raft create with the fallback block = %v", err)
			}
			if info.Raft == nil || info.Raft.ClusterMode != database.RaftNone {
				t.Fatalf("recorded raft = %+v, want the cluster mode none fallback", info.Raft)
			}
		})
	}
}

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

// TestCreateForTenant_DedicatedWAL_Persisted verifies the per-tenant-KEY WAL
// opt-in is honored for a dedicated-raft database when both the entitlement and
// the MaxDedicatedWALGroups quota permit it: the flag is persisted and the
// counter is reserved.
func TestCreateForTenant_DedicatedWAL_Persisted(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxTotalReplicas: 10, MaxDedicatedWALGroups: 5}}
	svc := newReplicaDatabaseService(t, raftTenant(t), f)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := raftDefaultDBConfig("app")
	cfg.DedicatedWAL = true
	got, err := svc.CreateForTenant(ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if !got.DedicatedWAL {
		t.Errorf("persisted DedicatedWAL = false, want true")
	}
	if f.incWAL != 1 {
		t.Errorf("dedicated-WAL increment = %d, want 1", f.incWAL)
	}
}

// TestCreateForTenant_DedicatedWAL_OverQuota rejects an opt-in that would exceed
// MaxDedicatedWALGroups and reserves nothing (the gate fires before the raft
// reservation block).
func TestCreateForTenant_DedicatedWAL_OverQuota(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{
		MaxTotalReplicas:          10,
		MaxDedicatedWALGroups:     1,
		CurrentDedicatedWALGroups: 1,
	}}
	svc := newReplicaDatabaseService(t, raftTenant(t), f)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := raftDefaultDBConfig("app")
	cfg.DedicatedWAL = true
	_, err := svc.CreateForTenant(ctx, cfg)
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("CreateForTenant error = %v, want *quota.ExceededError", err)
	}
	if exceeded.Resource != quota.ResourceDedicatedWALGroups {
		t.Errorf("ExceededError.Resource = %v, want ResourceDedicatedWALGroups", exceeded.Resource)
	}
	if f.incWAL != 0 || f.incRaft != 0 {
		t.Errorf("an over-quota opt-in must reserve nothing; incWAL=%d incRaft=%d", f.incWAL, f.incRaft)
	}
}

// TestCreateForTenant_DedicatedWAL_EntitlementRejected rejects an opt-in when the
// tenant's plan permits dedicated raft but not the dedicated_wal feature.
func TestCreateForTenant_DedicatedWAL_EntitlementRejected(t *testing.T) {
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })

	entChecker := &mockEntitlementChecker{
		featureFn: func(_ context.Context, tenantID, feature string) error {
			if feature == quota.FeatureDedicatedWAL {
				return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
			}
			return nil
		},
	}
	svc := NewDatabaseService(mgr, WithEntitlementChecker(entChecker))
	ctx := tenant.WithTenantID(context.Background(), "acme")

	cfg := raftDBConfig("dedicated")
	cfg.DedicatedWAL = true
	_, err := svc.CreateForTenant(ctx, cfg)
	var entErr *quota.EntitlementError
	if !errors.As(err, &entErr) {
		t.Fatalf("CreateForTenant error = %v, want *quota.EntitlementError", err)
	}
	if entErr.Feature != quota.FeatureDedicatedWAL {
		t.Errorf("EntitlementError.Feature = %q, want %q", entErr.Feature, quota.FeatureDedicatedWAL)
	}
}

// TestCreateForTenant_DedicatedWAL_NonRaftCleared verifies that a dedicated-WAL
// opt-in on a non-raft backend is silently cleared (never persisted or metered).
func TestCreateForTenant_DedicatedWAL_NonRaftCleared(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxDedicatedWALGroups: 5}}
	// A prefix tenant so the IsolationRaft raft-default path does not run.
	info := &tenant.TenantInfo{ID: "rt", IsolationType: tenant.IsolationPrefix}
	svc := newReplicaDatabaseService(t, info, f)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := testDBConfig("app") // memory/file backend, not raft
	cfg.DedicatedWAL = true
	got, err := svc.CreateForTenant(ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if got.DedicatedWAL {
		t.Errorf("non-raft DedicatedWAL must be cleared, got true")
	}
	if f.incWAL != 0 {
		t.Errorf("non-raft opt-in must not reserve the dedicated-WAL counter; incWAL=%d", f.incWAL)
	}
}

// TestCreateForTenant_DedicatedWAL_CounterRoundTrip verifies the dedicated-WAL
// counter is reserved on create and released on drop.
func TestCreateForTenant_DedicatedWAL_CounterRoundTrip(t *testing.T) {
	f := &fakeReplicaQuota{q: &quota.Quotas{MaxTotalReplicas: 10, MaxDedicatedWALGroups: 5}}
	svc := newReplicaDatabaseService(t, raftTenant(t), f)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	cfg := raftDefaultDBConfig("app")
	cfg.DedicatedWAL = true
	if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if err := svc.DropForTenant(ctx, "app"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if f.incWAL != 1 || f.decWAL != 1 {
		t.Errorf("dedicated-WAL counter round-trip: inc=%d dec=%d, want 1/1", f.incWAL, f.decWAL)
	}
}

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

// newTestDatabaseServiceWithNoDrainWait is newTestDatabaseServiceWithBarrier
// with a system barrier whose seal does not wait for its stores to drain, so
// a database barrier inheriting it seals at once and reports any store still
// in flight as a *quiesce.DrainTimeoutError.
func newTestDatabaseServiceWithNoDrainWait(t *testing.T) *DatabaseService {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := claimingManager(t, logger, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })

	sys, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1, SealDrainTimeout: -1}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("system barrier: %v", err)
	}
	if err := sys.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("init system: %v", err)
	}
	reg, err := seal.NewBarrierRegistry(testLogger(), sys)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	bm, err := database.NewDatabaseBarrierManager(logger, reg.SystemBarrier())
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetBarrierManager(bm)
	svc, ok := NewDatabaseService(mgr, WithBarrierManager(bm)).(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService() did not return *DatabaseService")
	}
	return svc
}

// TestSealDatabase_DrainTimeoutStillMarksSealedAndEndsStreams: a database
// seal whose drain runs out has still sealed the barrier and wiped its key,
// so it marks the database sealed and ends its streams and its tenant's SQL
// sessions, and returns the *quiesce.DrainTimeoutError naming the store left
// in flight.
func TestSealDatabase_DrainTimeoutStillMarksSealedAndEndsStreams(t *testing.T) {
	svc := newTestDatabaseServiceWithNoDrainWait(t)
	deferred := clusterseal.NewDeferred() // inactive: seals are node-local
	svc.sealer = deferred
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)
	cfg := testDBConfig("secure")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateForTenantWithCredentials(ctx, cfg, seal.MustCredentials(context.Background(), []byte("s3cret-passphrase"))); err != nil {
		t.Fatal(err)
	}
	streams := deferred.Streams()
	watch, err := streams.SubscribeServing(tenantid.System, "secure", nil)
	if err != nil {
		t.Fatal(err)
	}
	session, err := streams.SubscribeTenantServing(tenantid.System, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Hold one operation in flight on the database barrier's quiesce gate,
	// so its drain runs out.
	gated, ok := svc.barrierMgr.GetBarrier("secure", tenantid.System).(interface{ Quiesce() *quiesce.Gate })
	if !ok {
		t.Fatal("the database barrier exposes no quiesce gate")
	}
	held := gated.Quiesce().Register("held-store")
	if err := held.Acquire(); err != nil {
		t.Fatal(err)
	}
	defer held.Release()

	err = svc.SealDatabase(ctx, "secure")
	var timeout *quiesce.DrainTimeoutError
	if !errors.As(err, &timeout) || len(timeout.Stores) != 1 || timeout.Stores[0] != "held-store" {
		t.Fatalf("SealDatabase with a store in flight = %v; want a DrainTimeoutError naming held-store", err)
	}
	info, err := svc.Get("secure")
	if err != nil {
		t.Fatalf("Get() after seal error = %v", err)
	}
	if info.Status != database.StatusSealed {
		t.Fatalf("Status after a drain-timed-out seal = %q, want %q", info.Status, database.StatusSealed)
	}
	for name, sub := range map[string]*clusterseal.Subscription{"watch": watch, "SQL session": session} {
		select {
		case <-sub.Done():
		default:
			t.Fatalf("the database's %s outlived a drain-timed-out seal", name)
		}
		var sealed *clusterseal.SealedError
		if !errors.As(sub.Cause(), &sealed) {
			t.Fatalf("%s ended with %v; want a *clusterseal.SealedError", name, sub.Cause())
		}
	}
}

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

// TestDatabaseQuorumSeal_ActiveRecordsTheDatabaseSeal: a Shamir database's
// seal quorum writes its cluster seal record and the enforcement -- which
// seals a quorum-sealed barrier, as every node holding it must -- seals it
// here; the unseal quorum clears the record. A single caller's seal is still
// refused, before anything is recorded.
func TestDatabaseQuorumSeal_ActiveRecordsTheDatabaseSeal(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	sealer := clustersealtest.New(true)
	svc.sealer = sealer
	sealer.OnSeal(func(b clusterseal.Barrier) error { return svc.SealDatabaseLocal(b.Tenant(), b.Database()) })
	ctx := dbAdminCtx("acme")
	holders := claimedDatabaseHolders(t, svc, ctx)
	b := clusterseal.DatabaseBarrier("acme", "vault")

	if err := svc.SealDatabase(ctx, "vault"); !errors.Is(err, seal.ErrShamirBarrierRequiresQuorum) {
		t.Fatalf("single-caller seal = %v, want ErrShamirBarrierRequiresQuorum", err)
	}
	if len(sealer.Seals()) != 0 {
		t.Fatal("a refused single-caller seal was recorded")
	}

	for _, h := range holders {
		if _, err := submitDBSvc(t, svc, ctx, seal.OpSeal, h); err != nil {
			t.Fatal(err)
		}
	}
	if got := sealer.Seals(); len(got) != 1 || got[0] != b {
		t.Fatalf("seals = %v, want the database barrier once", got)
	}
	if db, _ := mgr.Get("vault"); db.Status() != database.StatusSealed {
		t.Fatalf("status after the seal quorum = %q, want sealed", db.Status())
	}

	for _, h := range holders {
		if _, err := submitDBSvc(t, svc, ctx, seal.OpUnseal, h); err != nil {
			t.Fatal(err)
		}
	}
	if got := sealer.Clears(); len(got) != 1 || got[0] != b {
		t.Fatalf("clears = %v, want the database barrier once", got)
	}
	if db, _ := mgr.Get("vault"); db.Status() != database.StatusOpen {
		t.Fatalf("status after the unseal quorum = %q, want open", db.Status())
	}
}

// TestDatabaseQuorumSeal_RecordRefusedLeavesTheDatabaseOpen: a seal quorum
// whose record definitely was not written reports the typed error and leaves
// the database open.
func TestDatabaseQuorumSeal_RecordRefusedLeavesTheDatabaseOpen(t *testing.T) {
	svc, mgr := newHolderDatabaseService(t)
	sealer := clustersealtest.New(true)
	sealer.SetSealRefusal(&clusterseal.SealEpochConflictError{Barrier: clusterseal.DatabaseBarrier("acme", "vault")})
	svc.sealer = sealer
	ctx := dbAdminCtx("acme")
	holders := claimedDatabaseHolders(t, svc, ctx)

	if _, err := submitDBSvc(t, svc, ctx, seal.OpSeal, holders[0]); err != nil {
		t.Fatal(err)
	}
	_, err := submitDBSvc(t, svc, ctx, seal.OpSeal, holders[1])
	var conflict *clusterseal.SealEpochConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want *clusterseal.SealEpochConflictError", err)
	}
	st, err := svc.DatabaseBarrierStatus(ctx, "vault")
	if err != nil || st.Sealed {
		t.Fatalf("status = %+v, %v; want unsealed", st, err)
	}
	if db, _ := mgr.Get("vault"); db.Status() == database.StatusSealed {
		t.Fatal("the database is marked sealed although the record was not written")
	}
}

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

// registryLockWindow is how long the test waits for a call that takes the
// database registry's lock. Under the routed submission the call is blocked
// until the submission returns, so the wait expires; a submission that
// bypassed the registry holds no lock, and the call returns at once.
const registryLockWindow = 100 * time.Millisecond

// TestDatabaseBarrierQuorumSubmit_UnsealRunsUnderTheRegistryLock pins the
// route of a database unseal quorum: DatabaseBarrierQuorumSubmit submits
// through DatabaseBarrierManager.SubmitHolderShare, so the unseal it
// completes runs under the database registry's lock -- ordered against a
// whole-node seal -- rather than against the barrier directly. The barrier's
// unseal observer, which runs inside the completing submission, asks for the
// registry's pending unseals, which takes that lock: it must not get it until
// the submission is done.
func TestDatabaseBarrierQuorumSubmit_UnsealRunsUnderTheRegistryLock(t *testing.T) {
	svc, _ := newHolderDatabaseService(t)
	ctx := dbAdminCtx("acme")
	holders := claimedDatabaseHolders(t, svc, ctx)
	for _, h := range holders {
		if _, err := submitDBSvc(t, svc, ctx, seal.OpSeal, h); err != nil {
			t.Fatal(err)
		}
	}
	_, barrier, err := svc.barrierMgr.Holders("vault", "acme")
	if err != nil {
		t.Fatal(err)
	}

	observed := false
	lockFree := false
	barrier.OnUnsealed(func(context.Context) {
		observed = true
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = svc.barrierMgr.PendingUnseals()
		}()
		select {
		case <-done:
			lockFree = true
		case <-time.After(registryLockWindow):
		}
	})

	if _, err := submitDBSvc(t, svc, ctx, seal.OpUnseal, holders[0]); err != nil {
		t.Fatal(err)
	}
	out, err := submitDBSvc(t, svc, ctx, seal.OpUnseal, holders[1])
	if err != nil || !out.Complete {
		t.Fatalf("unseal quorum = %+v, %v", out, err)
	}
	if !observed {
		t.Fatal("precondition: the unseal observer never ran")
	}
	if lockFree {
		t.Fatal("the unseal quorum ran outside the database registry's lock: it bypassed DatabaseBarrierManager.SubmitHolderShare")
	}
}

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

// TestSealDatabase_NodeLocalEndsTheDatabasesStreams: before cluster sealing
// is active a database seal is node-local, and it still ends the database's
// open streams and its tenant's SQL sessions -- both subscribe to the node's
// stream registry -- and leaves another database's streams.
func TestSealDatabase_NodeLocalEndsTheDatabasesStreams(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)
	deferred := clusterseal.NewDeferred() // inactive: seals are node-local
	svc.sealer = deferred
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)
	cfg := testDBConfig("secure")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateForTenantWithCredentials(ctx, cfg, seal.MustCredentials(context.Background(), []byte("s3cret-passphrase"))); err != nil {
		t.Fatal(err)
	}
	streams := deferred.Streams()
	watch, err := streams.SubscribeServing(tenantid.System, "secure", nil)
	if err != nil {
		t.Fatal(err)
	}
	session, err := streams.SubscribeTenantServing(tenantid.System, nil)
	if err != nil {
		t.Fatal(err)
	}
	other, err := streams.SubscribeServing(tenantid.System, "other", nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.SealDatabase(ctx, "secure"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	for name, sub := range map[string]*clusterseal.Subscription{"watch": watch, "SQL session": session} {
		select {
		case <-sub.Done():
		default:
			t.Fatalf("the database's %s outlived its node-local seal", name)
		}
	}
	select {
	case <-other.Done():
		t.Fatal("another database's stream was ended")
	default:
	}
}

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

// TestDatabaseService_VolumeTenant_ReservedHostDirectoryNames pins SEC-9: a
// volume-isolated tenant's database is stored at
// {DataRoot}/databases/<name>, the directory that also holds the tenant's own
// Raft host -- its WAL at databases/wal and its node-host state at
// databases/nodehost. A database named after either was created inside that
// state. The names must be refused with a typed error before any directory is
// made.
func TestDatabaseService_VolumeTenant_ReservedHostDirectoryNames(t *testing.T) {
	for _, name := range []string{"wal", "nodehost", "WAL"} {
		t.Run(name, func(t *testing.T) {
			dataRoot := t.TempDir()
			mgr := databasetest.NewManager(nil, t.TempDir())
			t.Cleanup(func() { _ = mgr.Close() })
			lookup := &fakeTenantInfoLookup{info: &tenant.TenantInfo{
				ID:            "acme",
				IsolationType: tenant.IsolationVolume,
				VolumePool:    "default",
			}}
			svc := NewDatabaseService(mgr, WithTenantInfoLookup(lookup),
				WithTenantDataRootResolver(&fakeDataRootResolver{roots: map[string]string{"acme": dataRoot}}))
			ctx := tenant.WithTenantID(context.Background(), "acme")

			_, err := svc.CreateForTenant(ctx, testDBConfig(name))
			var reserved *database.ReservedNameError
			if !errors.As(err, &reserved) {
				t.Fatalf("CreateForTenant(%q) error = %v (%T), want *database.ReservedNameError", name, err, err)
			}
			if _, statErr := os.Stat(filepath.Join(dataRoot, "databases", name)); !os.IsNotExist(statErr) {
				t.Fatalf("the refused create touched %s: %v", filepath.Join(dataRoot, "databases", name), statErr)
			}
		})
	}
}
