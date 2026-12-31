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

//go:build integration

package integration_test

// The residue test: no system store of a three-node cluster holds a record that
// names a tenant, in the key or in the value, unless a table in
// tenant_residue_tables_test.go lists its key.
//
//   - The cluster runs under a strict floor with one tenant of each isolation
//     type, two that were deleted, and one whose own barrier still waits for
//     its administrator. Each live tenant is used end to end: users, roles,
//     factors, certificates, invitations, databases, collections, locks,
//     sequences, time series, vectors and an encryption migration; one is
//     sealed and unsealed at the end.
//   - Every tenant id and every name a tenant chose is a string no other
//     record holds, so a key or value that contains one belongs to a tenant.
//   - The stores are the system shard, by a range over every key it holds, the
//     names in the vector and time series shards, each node's own seal store,
//     and the paths and top-level files of each node's data directory, the
//     audit trail among them.
//   - A scan that reads too little finds nothing, so the test also fails when a
//     store holds fewer keys than the cluster writes, when a record the closed
//     list names is not found, and when a data directory holds an entry the
//     scan does not know.

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	residuePassphrase = "tenant-residue-integration-secret"
	residuePIN        = "residue-so-pin-4711"
)

// residueStore names a system store the scan reads.
type residueStore string

const (
	systemShard     residueStore = "system shard"
	sealStore       residueStore = "seal store"
	vectorShard     residueStore = "vector shard"
	timeSeriesShard residueStore = "time series shard"
	dataDir         residueStore = "data directory"
)

// residueTenant is one tenant of the scan. Its id, and each name derived from
// it, is found in no record of another tenant or of the platform.
type residueTenant struct {
	id        string
	isolation tenant.IsolationType
	// token stands for the id in a finding's key.
	token string
}

var (
	residueShared  = residueTenant{id: "zqtshared", isolation: tenant.IsolationPrefix, token: "{prefix}"}
	residueBarrier = residueTenant{id: "zqtbarrier", isolation: tenant.IsolationBarrier, token: "{barrier}"}
	residueVolume  = residueTenant{id: "zqtvolume", isolation: tenant.IsolationVolume, token: "{volume}"}
	residueRaft    = residueTenant{id: "zqtraft", isolation: tenant.IsolationRaft, token: "{raft}"}
	// residueDeleted and residueDeletedShared are created and deleted.
	residueDeleted       = residueTenant{id: "zqtdeleted", isolation: tenant.IsolationBarrier, token: "{deleted}"}
	residueDeletedShared = residueTenant{id: "zqtretired", isolation: tenant.IsolationPrefix, token: "{deleted}"}
	// residuePending manages its own barrier, which nobody has set up.
	residuePending = residueTenant{id: "zqtpending", isolation: tenant.IsolationBarrier, token: "{pending}"}

	residueUsed = []residueTenant{residueShared, residueBarrier, residueVolume, residueRaft}
	residueAll  = append(slices.Clone(residueUsed), residueDeleted, residueDeletedShared, residuePending)
)

// residueNameKinds are the kinds of name a tenant chooses. A name is
// residueName(kind, tenant).
var residueNameKinds = []string{
	"admin", "so", "officer", "user", "role", "invitee", "db", "collection", "field",
	"lock", "holder", "metric", "vector", "key", "delegate",
}

// residueName is the name of kind that t chose. It does not contain t's id, so
// a finding tells an id from a name.
func residueName(kind string, t residueTenant) string {
	return "zqn" + kind + strings.TrimPrefix(t.id, "zqt")
}

// residueMark is a string that ties a record to a tenant, and what stands for
// it in a finding's key.
type residueMark struct {
	text  string
	token string
	// chosen is whether the tenant chose the string: a name, not its id.
	chosen bool
	// forms are the ways a value may hold the string.
	forms [][]byte
}

// residueMarks lists every tenant id and every tenant-chosen name.
var residueMarks = sync.OnceValue(func() []residueMark {
	mark := func(text, token string, chosen bool) residueMark {
		m := residueMark{text: text, token: token, chosen: chosen, forms: [][]byte{[]byte(text)}}
		// The value of a record may hold the string inside base64, at any of
		// three alignments: only the characters no neighbour changes are kept.
		for skip := range 3 {
			whole := base64.RawStdEncoding.EncodeToString(append(make([]byte, skip), text...))
			first := (skip*8 + 5) / 6
			last := (skip + len(text)) * 8 / 6
			m.forms = append(m.forms, []byte(whole[first:last]))
		}
		return m
	}
	var marks []residueMark
	for _, t := range residueAll {
		marks = append(marks, mark(t.id, t.token, false))
		for _, kind := range residueNameKinds {
			marks = append(marks, mark(residueName(kind, t), "{"+kind+"}", true))
		}
	}
	return marks
})

// residueFinding is one kind of tenant record in a system store.
type residueFinding struct {
	store residueStore
	// key is the record's key with each tenant id and name replaced by its
	// token.
	key string
	// named is whether the record holds a name a tenant chose, not only its id.
	named bool
	// example is one key as stored.
	example string
	// holds lists the tokens found in the key and value.
	holds string
}

// residueScan is what one run of the cluster left in its system stores.
type residueScan struct {
	// keys counts the keys read, by store and node.
	keys map[residueStore][]int
	// patterns holds the key of every record of the system shard, with each
	// tenant id and name replaced by its token.
	patterns map[string]bool
	// dirs holds the names at the top of the nodes' data directories.
	dirs map[string]bool
	// findings holds every record that names a tenant.
	findings []residueFinding
}

// add records the key and the values stored under it, when they name a tenant.
func (s *residueScan) add(store residueStore, key string, values ...[]byte) {
	pattern := key
	var tokens []string
	named := false
	for _, m := range residueMarks() {
		found := strings.Contains(key, m.text)
		if found {
			pattern = strings.ReplaceAll(pattern, m.text, m.token)
		}
		for _, v := range values {
			// PEM breaks its base64 into lines, escaped inside JSON.
			flat := bytes.ReplaceAll(bytes.ReplaceAll(v, []byte("\n"), nil), []byte(`\n`), nil)
			for _, form := range m.forms {
				found = found || bytes.Contains(v, form) || bytes.Contains(flat, form)
			}
		}
		if found {
			named = named || m.chosen
			if !slices.Contains(tokens, m.token) {
				tokens = append(tokens, m.token)
			}
		}
	}
	if store == systemShard {
		s.patterns[pattern] = true
	}
	if len(tokens) == 0 {
		return
	}
	s.findings = append(s.findings, residueFinding{
		store: store, key: pattern, named: named, example: key, holds: strings.Join(tokens, " "),
	})
}

// residueNode is one node of the scan's cluster.
type residueNode struct {
	*qrdbnode.Node
	dataDir string
	pins    *auth.SOAuthenticator
}

// lateKV is the store of an SO PIN authenticator that is built before the node
// whose system store it uses.
type lateKV struct{ kvstore.AtomicKVStore }

// residueScanOnce runs the cluster once for the tests that read its scan.
var residueScanOnce struct {
	sync.Once
	scan *residueScan
}

func scanResidue(t *testing.T) *residueScan {
	t.Helper()
	residueScanOnce.Do(func() {
		nodes := startResidueNodes(t)
		useResidueTenants(t, nodes)
		scan := &residueScan{keys: map[residueStore][]int{}, patterns: map[string]bool{}, dirs: map[string]bool{}}
		for i, n := range nodes {
			scan.readSystemShard(t, i, n)
			scan.readSealStore(t, i, n)
			scan.readVectorShard(t, i, n)
			scan.readTimeSeriesShard(t, i, n)
			scan.readDataDir(t, i, n)
		}
		residueScanOnce.scan = scan
	})
	if residueScanOnce.scan == nil {
		t.Fatal("the scan did not complete; the first test that ran it says why")
	}
	return residueScanOnce.scan
}

// startResidueNodes opens three embedded nodes under a passphrase seal, each
// with its own audit trail in its data directory, as qrdbd keeps it.
func startResidueNodes(t *testing.T) []*residueNode {
	t.Helper()
	const n = 3
	ca := generateTestCA(t)
	raftPorts, quicPorts := allocatePorts(t, n), allocatePorts(t, n)
	adminPorts, grpcPorts := allocateTCPPorts(t, n), allocateTCPPorts(t, n)
	members := make(map[uint64]string, n)
	var peerAdmin []qrdbconfig.PeerAdminEntry
	certs, keys := make([]string, n), make([]string, n)
	for i := range n {
		addr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		members[uint64(i+1)] = addr
		peerAdmin = append(peerAdmin, qrdbconfig.PeerAdminEntry{RaftAddr: addr, AdminURL: fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])})
		certs[i], keys[i] = ca.generateNodeCertWithSPIFFE(t, addr, fwdTrustDomain)
	}

	holderCA, _ := ceremonytest.NewCA(t, "Residue Holder CA")
	nodes, errs, stores := make([]*residueNode, n), make([]error, n), make([]*lateKV, n)
	var wg sync.WaitGroup
	for i := range n {
		member := &fwdNode{raftAddr: members[uint64(i+1)], admin: adminPorts[i], grpc: grpcPorts[i], quic: quicPorts[i]}
		cfg := fwdEmbeddedConfig(t, member, i, t.TempDir(), quicPorts[i], peerAdmin, embeddedPeerIdentities(t, i, certs))
		cfg.Seal.Strategy = string(seal.StrategyPassphrase)
		// The scan is about where a record lives, not who may write it.
		cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
		opts, serverOpts := fwdEmbeddedOptions(t, ca, certs[i], keys[i], func(*testCA) []qrdbnode.NodeOption { return homeNodeOptions() })
		trail, err := audit.OpenTrailIn(cfg.Raft.DataDir, audit.DefaultTrailFile)
		if err != nil {
			t.Fatalf("node %d: OpenTrailIn: %v", i+1, err)
		}
		t.Cleanup(func() { _ = trail.Close() })
		stores[i] = &lateKV{}
		pins, err := auth.NewSOAuthenticator(stores[i], trail, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("node %d: NewSOAuthenticator: %v", i+1, err)
		}
		serverOpts = append(serverOpts, server.WithAuditLogger(trail), server.WithSOAuthenticator(pins), server.WithCeremonyCA(holderCA),
			// The work journal lists a collection until a sweep: none runs before the scan.
			server.WithCollectionSweep(time.Hour, time.Hour))
		wg.Go(func() {
			node, err := qrdbnode.NewClusteredNode(context.Background(), cfg, members, serverOpts, opts...)
			if err != nil {
				errs[i] = err
				return
			}
			nodes[i] = &residueNode{Node: node, dataDir: cfg.Raft.DataDir, pins: pins}
			if node.IsSealed() {
				errs[i] = node.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte(residuePassphrase)))
			}
		})
	}
	wg.Wait()
	t.Cleanup(func() {
		for _, node := range nodes {
			if node != nil {
				_ = node.Close()
			}
		}
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("start node %d: %v", i+1, err)
		}
	}
	for i, node := range nodes {
		if !pollUntil(trustedDomainWindow, 100*time.Millisecond, func() bool { return node.Services() != nil }) {
			t.Fatalf("node %d was not admitted: %v", i+1, node.Refusal())
		}
		kv, ok := lifecycle.NewKVStoreAdapter(node.Services().KV).(kvstore.AtomicKVStore)
		if !ok {
			t.Fatalf("node %d's system store has no guarded writes", i+1)
		}
		stores[i].AtomicKVStore = kv
		waitForEmbeddedRaftTenantFeatures(t, node.Node)
	}
	return nodes
}

// useResidueTenants creates the tenants and writes one record of every kind
// for each.
func useResidueTenants(t *testing.T, nodes []*residueNode) {
	t.Helper()
	ctx := context.Background()
	n := nodes[0]
	svc := n.Services()
	pools, ok := n.BarrierRegistry().VolumeService()
	if !ok {
		t.Fatal("the node attached no volume catalog")
	}
	if err := retry(func() error {
		_, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"})
		return err
	}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	floors, ok := svc.Tenant.(interface {
		SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error
	})
	if !ok {
		t.Fatalf("tenant service %T cannot set the cluster floor", svc.Tenant)
	}
	if err := floors.SetClusterIsolationPolicy(ctx, tenant.ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy: %v", err)
	}

	for _, rt := range residueUsed {
		onboardResidueTenant(t, n, rt)
		useResidueTenant(t, n, rt)
	}
	onboardResidueTenant(t, n, residueDeleted)
	onboardResidueTenant(t, n, residueDeletedShared)
	onboardResidueTenant(t, n, residuePending)
	enrolResidueOfficer(t, n, residuePending)
	enrolResidueOfficer(t, n, residueShared)
	// The migration of a tenant's own barrier names no database.
	migrateResidueScope(t, n, residueBarrier, "")
	for _, rt := range []residueTenant{residueDeleted, residueDeletedShared} {
		if err := svc.Tenant.DeleteTenant(ctx, rt.id); err != nil {
			t.Fatalf("DeleteTenant(%s): %v", rt.id, err)
		}
	}
	sealed := tenant.WithTenantID(sdk.ContextWithTenant(ctx, residueBarrier.id), residueBarrier.id)
	if err := svc.Tenant.TenantBarrierSeal(sealed, residueBarrier.id); err != nil {
		t.Fatalf("TenantBarrierSeal(%s): %v", residueBarrier.id, err)
	}
	if err := svc.Tenant.TenantBarrierUnseal(sealed, residueBarrier.id, []byte(residuePassphrase)); err != nil {
		t.Fatalf("TenantBarrierUnseal(%s): %v", residueBarrier.id, err)
	}
}

// onboardResidueTenant creates rt with its first admin and its security
// officer. residuePending manages its own barrier; the others' are managed by
// the system.
func onboardResidueTenant(t *testing.T, n *residueNode, rt residueTenant) {
	t.Helper()
	req := &service.OnboardTenantRequest{
		ID:                rt.id,
		Name:              rt.id,
		IsolationType:     rt.isolation,
		BarrierAutoUnseal: rt != residuePending,
		AdminUsername:     residueName("admin", rt),
		SOUsername:        residueName("so", rt),
		SOPIN:             []byte(residuePIN),
	}
	if rt == residuePending {
		// This node signs no certificate for an account that waits for its
		// tenant's barrier, so those accounts bring their own.
		ca := generateTestCA(t)
		for name, cert := range map[string]*[]byte{req.AdminUsername: &req.AdminCertPEM, req.SOUsername: &req.SOCertPEM} {
			*cert = ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(name, rt.id),
				qrdbdharness.WithClusterTrustDomain(fwdTrustDomain)).CertPEM
		}
		req.TrustAnchorsPEM = ca.CertPEM
	} else {
		for name, csr := range map[string]*[]byte{req.AdminUsername: &req.AdminCSRPEM, req.SOUsername: &req.SOCSRPEM} {
			var err error
			if _, *csr, err = certtest.NewCSR(name); err != nil {
				t.Fatalf("NewCSR(%s): %v", name, err)
			}
		}
	}
	if _, err := n.Services().TenantOnboarding.OnboardTenant(context.Background(), req); err != nil {
		t.Fatalf("OnboardTenant(%s): %v", rt.id, err)
	}
}

// enrolResidueOfficer enrols a share holder for rt's barrier, which nobody has
// initialized.
func enrolResidueOfficer(t *testing.T, n *residueNode, rt residueTenant) {
	t.Helper()
	name := residueName("officer", rt)
	_, csrPEM, err := certtest.NewCSR(name)
	if err != nil {
		t.Fatalf("NewCSR(%s): %v", name, err)
	}
	if _, err := n.Services().Tenant.TenantBarrierOfficerRegister(context.Background(), rt.id, &ceremony.RegisterOfficerRequest{
		Username: name, CSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("TenantBarrierOfficerRegister(%s): %v", rt.id, err)
	}
}

// useResidueTenant writes one record of every kind rt can hold.
func useResidueTenant(t *testing.T, n *residueNode, rt residueTenant) {
	t.Helper()
	ctx := tenant.WithTenantID(sdk.ContextWithTenant(context.Background(), rt.id), rt.id)
	svc := n.Services()
	name := func(kind string) string { return residueName(kind, rt) }
	step := func(what string, f func() error) {
		t.Helper()
		if err := retry(f); err != nil {
			t.Fatalf("%s: %s: %v", rt.id, what, err)
		}
	}

	r, err := svc.Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name: name("role"), TenantID: rt.id, Permissions: []permission.Permission{permission.KVGet},
	})
	if err != nil {
		t.Fatalf("%s: CreateRole: %v", rt.id, err)
	}
	u, err := svc.User.CreateUser(ctx, &user.CreateUserRequest{
		Username: name("user"), Email: name("user") + "@db.example.com", TenantID: rt.id, RoleIDs: []string{r.ID},
	})
	if err != nil {
		t.Fatalf("%s: CreateUser: %v", rt.id, err)
	}
	step("Add factor", func() error {
		return svc.UserAuthFactor.Add(ctx, u.ID, &auth.AuthFactor{
			UserID: u.ID, Type: auth.AuthFactorFIDO2, Label: name("key"), Credential: []byte(name("key")),
		})
	})
	_, csrPEM, err := certtest.NewCSR(name("user"))
	if err != nil {
		t.Fatalf("%s: NewCSR: %v", rt.id, err)
	}
	if _, err := svc.CertEnrollment.SignCertificate(ctx, &service.SignCertificateRequest{
		TenantID: rt.id, Username: name("user"), CSRPEM: csrPEM,
	}); err != nil {
		t.Fatalf("%s: SignCertificate: %v", rt.id, err)
	}
	if _, err := svc.Invitations.InviteUser(ctx, &service.InviteUserRequest{
		TenantID: rt.id, Username: name("invitee"), Email: name("invitee") + "@db.example.com", RoleIDs: []string{r.ID},
	}); err != nil {
		t.Fatalf("%s: InviteUser: %v", rt.id, err)
	}

	if _, err := svc.CertEnrollment.AddTrustAnchors(ctx, rt.id, generateTestCA(t).CertPEM); err != nil {
		t.Fatalf("%s: AddTrustAnchors: %v", rt.id, err)
	}
	if _, err := svc.CertEnrollment.PutDelegationPolicy(ctx, &service.DelegationPolicyRequest{
		TenantID: rt.id, Principal: name("delegate"), Scope: []string{string(permission.KVGet)},
	}); err != nil {
		t.Fatalf("%s: PutDelegationPolicy: %v", rt.id, err)
	}

	client := n.Client()
	if _, err := client.Database().CreateDatabase(ctx, transport.CreateDatabaseRequest{
		TenantID: rt.id, Name: name("db"), Backend: string(database.BackendPebble),
	}); err != nil {
		t.Fatalf("%s: CreateDatabase: %v", rt.id, err)
	}
	scoped, err := client.DatabaseScoped(name("db"))
	if err != nil {
		t.Fatalf("%s: DatabaseScoped: %v", rt.id, err)
	}
	step("Put", func() error { return scoped.KV().Put(ctx, name("key"), []byte("v")) })
	// The increment strategy allocates the document id from a sequence.
	// A raft tenant's collections live in its database's own shard, not in a
	// store this scan reads.
	if rt != residueRaft {
		step("CreateCollection", func() error {
			_, err := client.Collections().CreateCollection(ctx, transport.CreateCollectionRequest{
				Database: name("db"), Name: name("collection"), IDStrategy: service.IDStrategyIncrement,
				Indexes: []transport.CollectionIndexDefinition{{FieldName: name("field")}},
			})
			return err
		})
		step("InsertDocument", func() error {
			_, err := client.Collections().InsertDocument(ctx, transport.InsertDocumentRequest{
				Database: name("db"), Collection: name("collection"), Document: map[string]any{name("field"): "v"},
			})
			return err
		})
	}
	step("LockTryLock", func() error {
		_, err := scoped.Lock().LockTryLock(ctx, &transport.LockAcquireRequest{
			Key: name("lock"), HolderID: name("holder"), TTL: int64(time.Hour / time.Millisecond), Reentrant: true,
		})
		return err
	})
	step("TSWrite", func() error {
		return scoped.TimeSeries().TSWrite(ctx, &transport.TSDataPoint{
			Metric: name("metric"), Value: 1, TimestampNs: time.Now().UnixNano(),
		})
	})
	// A database of the other two tiers has no vector store.
	if rt == residueShared || rt == residueBarrier {
		step("CreateNamespace", func() error {
			_, err := scoped.Vector().CreateNamespace(ctx, &transport.CreateNamespaceRequest{
				Namespace: name("vector"), Dimension: 2, DistanceMetric: "cosine", IndexType: "flat",
			})
			return err
		})
		step("UpsertVector", func() error {
			_, err := scoped.Vector().UpsertVector(ctx, &transport.UpsertVectorRequest{
				Namespace: name("vector"), ID: 1, Vector: []float32{1, 0},
			})
			return err
		})
	}

	// A right PIN from a signed-in officer is remembered beside the commitment.
	officer := auth.WithIdentity(ctx, &auth.Identity{Subject: name("so"), TenantID: rt.id})
	if err := n.pins.VerifySOPIN(officer, rt.id, []byte(residuePIN)); err != nil {
		t.Fatalf("%s: VerifySOPIN: %v", rt.id, err)
	}
	migrateResidueScope(t, n, rt, name("db"))
}

// migrateResidueScope leaves the records of an encryption migration of one
// scope: a finished generation, the next one, and a node's answer to it. No
// embedded node coordinates such a migration, so the scan writes them through
// the store the coordinator uses.
func migrateResidueScope(t *testing.T, n *residueNode, rt residueTenant, db string) {
	t.Helper()
	ctx := context.Background()
	store := n.Services().ClusterMigStore
	start := func(generation uint64) {
		t.Helper()
		created, err := store.CompareAndSwapMigration(ctx, clustermig.MigrationVersion{}, &clustermig.ClusterMigration{
			TenantID: rt.id, Database: db, Target: seal.StrategyPassphrase, Generation: generation,
		})
		if err != nil || !created {
			t.Fatalf("%s: record migration %d of %q: created %v, %v", rt.id, generation, db, created, err)
		}
	}
	start(1)
	_, version, err := store.GetMigrationVersion(ctx, rt.id, db)
	if err != nil {
		t.Fatalf("%s: GetMigrationVersion: %v", rt.id, err)
	}
	if deleted, err := store.CompareAndDeleteMigration(ctx, version); err != nil || !deleted {
		t.Fatalf("%s: CompareAndDeleteMigration: deleted %v, %v", rt.id, deleted, err)
	}
	start(2)
	if err := store.PutNodeStatus(ctx, rt.id, db, &clustermig.NodeMigrationStatus{NodeID: "1", Generation: 2}); err != nil {
		t.Fatalf("%s: PutNodeStatus: %v", rt.id, err)
	}
}

// readSystemShard adds the system shard as node i holds it. A range over every
// key leaves none out, where a listing hides the prefixes the server reserves.
func (s *residueScan) readSystemShard(t *testing.T, i int, n *residueNode) {
	t.Helper()
	var records []*service.KeyValue
	// A linearizable read, so the node has applied every write before it.
	if err := retry(func() (err error) {
		records, _, _, err = n.Services().MVCC.Range(context.Background(), []byte{0x00}, []byte{0xFF})
		return err
	}); err != nil {
		t.Fatalf("node %d: read the system shard: %v", i+1, err)
	}
	for _, record := range records {
		s.add(systemShard, string(record.Key), record.Value)
	}
	s.keys[systemShard] = append(s.keys[systemShard], len(records))
}

// readSealStore adds node i's own seal store: each record as it is stored and,
// where the system barrier encrypted it, as it was written.
func (s *residueScan) readSealStore(t *testing.T, i int, n *residueNode) {
	t.Helper()
	ctx := context.Background()
	barrier := n.BarrierRegistry().SystemBarrier()
	records := map[string][]byte{}
	if err := barrier.ScanStored(ctx, "", func(key string, stored []byte) error {
		records[key] = bytes.Clone(stored)
		return nil
	}); err != nil {
		t.Fatalf("node %d: scan the seal store: %v", i+1, err)
	}
	for key, stored := range records {
		// A record the barrier did not encrypt does not decrypt; its stored
		// form is the one to read.
		plain, err := barrier.Get(ctx, key)
		if err != nil {
			plain = nil
		}
		s.add(sealStore, key, stored, plain)
	}
	s.keys[sealStore] = append(s.keys[sealStore], len(records))
}

// readVectorShard adds the names of the vector namespaces node i lists for each
// tenant. The listing takes the tenant's id off the name.
func (s *residueScan) readVectorShard(t *testing.T, i int, n *residueNode) {
	t.Helper()
	count := 0
	for _, rt := range residueAll {
		ctx := tenant.WithTenantID(context.Background(), rt.id)
		listed, err := n.Services().Vector.ListNamespaces(ctx, &service.ListNamespacesRequest{})
		if err != nil {
			t.Fatalf("node %d: list the vector namespaces of %s: %v", i+1, rt.id, err)
		}
		for _, namespace := range listed.Namespaces {
			s.add(vectorShard, namespace.Namespace)
			count++
		}
	}
	s.keys[vectorShard] = append(s.keys[vectorShard], count)
}

// readTimeSeriesShard adds the name of every metric node i lists.
func (s *residueScan) readTimeSeriesShard(t *testing.T, i int, n *residueNode) {
	t.Helper()
	metrics, err := n.Services().TimeSeries.ListMetrics("", 0)
	if err != nil {
		t.Fatalf("node %d: list the metrics: %v", i+1, err)
	}
	for _, metric := range metrics {
		s.add(timeSeriesShard, metric)
	}
	s.keys[timeSeriesShard] = append(s.keys[timeSeriesShard], len(metrics))
}

// readDataDir adds the path of every file and directory in node i's data
// directory, and what the files at its top hold: the audit trail is one.
func (s *residueScan) readDataDir(t *testing.T, i int, n *residueNode) {
	t.Helper()
	count := 0
	err := filepath.WalkDir(n.dataDir, func(path string, entry fs.DirEntry, err error) error {
		// The node is running, so a file may go between its listing and here.
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil || path == n.dataDir {
			return err
		}
		name, err := filepath.Rel(n.dataDir, path)
		if err != nil {
			return err
		}
		var content []byte
		if filepath.Dir(name) == "." {
			s.dirs[name] = true
			if entry.Type().IsRegular() {
				if content, err = os.ReadFile(path); err != nil {
					return err
				}
			}
		}
		s.add(dataDir, name, content)
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("node %d: read the data directory: %v", i+1, err)
	}
	s.keys[dataDir] = append(s.keys[dataDir], count)
}

// residueKeyForms returns a finding's key as a table may write it: with the
// token of its own tenant, with {isolated} for a live tenant that has a barrier
// of its own, and with {tenant} for any tenant.
func residueKeyForms(key string) []string {
	isolated := strings.NewReplacer("{barrier}", "{isolated}", "{volume}", "{isolated}", "{raft}", "{isolated}").Replace(key)
	anyTenant := strings.NewReplacer("{isolated}", "{tenant}", "{prefix}", "{tenant}", "{deleted}", "{tenant}", "{pending}", "{tenant}").Replace(isolated)
	return []string{key, isolated, anyTenant}
}

// matches reports whether e lists key.
func (e residueEntry) matches(store residueStore, key string) bool {
	if e.store != store {
		return false
	}
	prefix, open := strings.CutSuffix(e.key, "*")
	return slices.ContainsFunc(residueKeyForms(key), func(form string) bool {
		return form == e.key || open && strings.HasPrefix(form, prefix)
	})
}

// allowed reports whether f may stay where it is: its key is on a list of
// records that stay, and it holds no name a tenant chose.
func (f residueFinding) allowed() bool {
	return !f.named && slices.ContainsFunc(slices.Concat(residueAllowed, residueOnNode), func(e residueEntry) bool {
		return e.matches(f.store, f.key)
	})
}

func TestTenantResidue_SystemStoresHoldOnlyAllowedTenantKeys(t *testing.T) {
	scan := scanResidue(t)

	for store, floor := range residueFloors {
		counts := scan.keys[store]
		if len(counts) != 3 || slices.Min(counts) < floor {
			t.Errorf("read %v keys in the %s of the three nodes, want at least %d in each", counts, store, floor)
		}
	}
	for _, e := range residueAllowed {
		found := false
		for key := range scan.patterns {
			found = found || e.matches(systemShard, key)
		}
		if !found {
			t.Errorf("the system shard holds no %s: the scan does not reach a record that stays there", e.key)
		}
	}
	for name := range scan.dirs {
		if !slices.Contains(residueDataDir, name) {
			t.Errorf("the scan does not know the entry %q of a node's data directory", name)
		}
	}

	reported := map[string]bool{}
	for _, f := range scan.findings {
		listed := f.allowed() || slices.ContainsFunc(residueStillToMove, func(e residueEntry) bool { return e.matches(f.store, f.key) })
		if id := string(f.store) + f.key; !listed && !reported[id] {
			reported[id] = true
			t.Errorf("the %s holds a tenant's record that no table lists: %q names %s, for example at %q", f.store, f.key, f.holds, f.example)
		}
	}
}

func TestTenantResidue_ListedResidueIsStillThere(t *testing.T) {
	scan := scanResidue(t)
	for _, e := range residueStillToMove {
		if !slices.ContainsFunc(scan.findings, func(f residueFinding) bool { return !f.allowed() && e.matches(f.store, f.key) }) {
			t.Errorf("no record of the %s matches %s: take the entry out of residueStillToMove (%s)", e.store, e.key, e.why)
		}
	}
}
