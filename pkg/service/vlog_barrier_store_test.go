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

//go:build qrdb_vlog

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/transparency-dev/merkle/proof"
	"github.com/transparency-dev/merkle/rfc6962"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

const barrierTenantPass = "vault-pass"

// standaloneBarrierFixture is a standalone node's view of barrier tenant
// "vault": a registry holding its barrier over a raw memory backend, and a
// log service whose resolver has no home group for it.
type standaloneBarrierFixture struct {
	reg     *seal.BarrierRegistry
	backend *seal.MemoryBackend
	svc     LogService
	route   *logRoute
	ctx     context.Context
	// wrap, when set, replaces the KV store the source hands out.
	wrap func(kvstore.KVStore) kvstore.KVStore
	// node is the node's own host, which the system tenant resolves to.
	node dataFeatureHost
}

// dataFeatureHost is a Host that records the data features written to it, or
// refuses each with err.
type dataFeatureHost struct {
	*mockHost
	err      error
	recorded []feature.Feature
}

func (h *dataFeatureHost) RecordDataFeature(_ uint64, f feature.Feature) error {
	if h.err != nil {
		return h.err
	}
	h.recorded = append(h.recorded, f)
	return nil
}

// standaloneBarrierResolver resolves the system tenant to the node's host and
// no group for any other, as a standalone node's resolver does for a barrier
// tenant, and is the fixture's LogBarrierStoreSource.
type standaloneBarrierResolver struct{ f *standaloneBarrierFixture }

func (r *standaloneBarrierResolver) ResolveAuditShard(_ context.Context, tenantID string) (Host, uint64, error) {
	if tenantID == tenantid.System {
		return &r.f.node, 1, nil
	}
	return nil, 0, &BarrierStoreUnavailableError{TenantID: tenantID}
}

func (r *standaloneBarrierResolver) TenantLogStore(_ context.Context, tenantID string) (LogBarrier, kvstore.KVStore, error) {
	tb, err := r.f.reg.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	kv, err := seal.NewTenantBarrierKVStore(tb)
	if err != nil {
		return nil, nil, err
	}
	if r.f.wrap != nil {
		kv = r.f.wrap(kv)
	}
	return tb, kv, nil
}

func newStandaloneBarrierFixture(t *testing.T) *standaloneBarrierFixture {
	t.Helper()
	return newStandaloneBarrierFixtureWithSigners(t, nil)
}

// newStandaloneBarrierFixtureWithSigners is newStandaloneBarrierFixture
// with signers as the service's head-signer provider.
func newStandaloneBarrierFixtureWithSigners(t *testing.T, signers vlog.HeadSignerProvider) *standaloneBarrierFixture {
	t.Helper()
	ctx := context.Background()
	system, _ := newTestSoftwareBarrier(t)
	if err := system.Initialize(ctx, seal.MustCredentials(ctx, []byte("system-pass"))); err != nil {
		t.Fatalf("Initialize system: %v", err)
	}
	reg, err := seal.NewBarrierRegistry(testLogger(), system)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	f := &standaloneBarrierFixture{reg: reg, ctx: tenant.WithTenantID(ctx, "vault")}
	f.backend = f.registerVault(t)
	svc, err := NewLogService(LogServiceConfig{Resolver: &standaloneBarrierResolver{f: f}, Databases: noDatabases(t), Signers: signers})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	f.svc, f.route = svc, svc.(*logService).route
	return f
}

// registerVault registers and initializes a fresh barrier for "vault" over
// a fresh memory backend, returning the backend.
func (f *standaloneBarrierFixture) registerVault(t *testing.T) *seal.MemoryBackend {
	t.Helper()
	ctx := context.Background()
	strategy := cheapSoftwareStrategy(t, barrierTenantPass)
	backend := seal.NewMemoryBackend()
	tb, err := f.reg.RegisterTenant(ctx, "vault", backend, seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	if err := tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte(barrierTenantPass))); err != nil {
		t.Fatalf("Initialize vault: %v", err)
	}
	return backend
}

var barrierTenantRef = LogRef{Database: "ledger", Log: "events"}

// createAndAppend creates the fixture's log and appends entries to it.
func (f *standaloneBarrierFixture) createAndAppend(t *testing.T, entries [][]byte) *CreateLogResponse {
	t.Helper()
	created, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: barrierTenantRef, Origin: "example.test/vault/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	appended, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: entries})
	if err != nil || appended.FirstIndex != 0 || appended.Count != len(entries) {
		t.Fatalf("Append = %+v, %v; want first index 0, count %d", appended, err, len(entries))
	}
	return created
}

// headSize returns the size of the fixture log's head.
func (f *standaloneBarrierFixture) headSize(t *testing.T) uint64 {
	t.Helper()
	head, err := f.svc.Head(f.ctx, &HeadRequest{LogRef: barrierTenantRef})
	if err != nil {
		t.Fatalf("Head: %v", err)
	}
	return head.Head.Size
}

func TestLogService_ServesABarrierTenantOnItsStandaloneBarrier(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	entries := [][]byte{[]byte("vault-entry-alpha-0001"), []byte("vault-entry-bravo-0002"), []byte("vault-entry-charlie-0003")}
	created := f.createAndAppend(t, entries)
	got, err := f.svc.GetEntries(f.ctx, &GetEntriesRequest{LogRef: barrierTenantRef})
	if err != nil || len(got.Entries) != len(entries) {
		t.Fatalf("GetEntries = %+v, %v; want %d entries", got, err, len(entries))
	}
	for i, e := range got.Entries {
		if e.Index != uint64(i) || !bytes.Equal(e.Body, entries[i]) {
			t.Errorf("entry %d = %d %q, want %d %q", i, e.Index, e.Body, i, entries[i])
		}
	}
	if size := f.headSize(t); size != 3 {
		t.Fatalf("head size = %d, want 3", size)
	}
	if proof, err := f.svc.ProveInclusion(f.ctx, &InclusionRequest{LogRef: barrierTenantRef, Index: 1, Size: 3}); err != nil || len(proof.Hashes) == 0 {
		t.Fatalf("ProveInclusion = %+v, %v; want a proof", proof, err)
	}
	if proof, err := f.svc.ProveConsistency(f.ctx, &ConsistencyRequest{LogRef: barrierTenantRef, Size1: 1, Size2: 3}); err != nil || len(proof.Hashes) == 0 {
		t.Fatalf("ProveConsistency = %+v, %v; want a proof", proof, err)
	}
	signed, err := f.svc.SignHead(f.ctx, &SignHeadRequest{LogRef: barrierTenantRef})
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	pub, err := created.Key.Public()
	if err != nil {
		t.Fatalf("created key: %v", err)
	}
	if err := vlog.VerifyHead(pub, "example.test/vault/events", signed.Head); err != nil || signed.Head.Size != 3 {
		t.Fatalf("VerifyHead(size %d) = %v; want a verified head of size 3", signed.Head.Size, err)
	}

	// Every record is in the reserved keyspace, none in the home store's.
	tb, err := f.reg.GetTenant("vault")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	ctx := context.Background()
	if keys, err := tb.List(ctx, barrierLogPrefix); err != nil || len(keys) == 0 {
		t.Fatalf("List(%s) = %v, %v; want the log's records", barrierLogPrefix, keys, err)
	}
	if keys, err := tb.List(ctx, tenant.HomeName+"/"); err != nil || len(keys) != 0 {
		t.Fatalf("List(%s/) = %v, %v; want nothing in the home keyspace", tenant.HomeName, keys, err)
	}

	// The raw backend holds no entry in plaintext.
	raw, err := f.backend.List(ctx, "")
	if err != nil || len(raw) == 0 {
		t.Fatalf("raw List = %v, %v; want the barrier's records", raw, err)
	}
	for _, k := range raw {
		v, err := f.backend.Get(ctx, k)
		if err != nil {
			t.Fatalf("raw Get(%s): %v", k, err)
		}
		for _, e := range entries {
			if bytes.Contains(v, e) || bytes.Contains([]byte(k), e) {
				t.Errorf("raw record %s holds %q in plaintext", k, e)
			}
		}
	}
}

// A barrier tenant's standalone log store is under the node's data directory,
// so its first write records verifiable-log data through the node's own host,
// and a record that fails refuses the write before the store holds anything.
func TestLogService_StandaloneBarrierWriteRecordsLogData(t *testing.T) {
	refused := &featuregate.LedgerError{Op: "write", Path: "ledger", Err: errors.New("read-only")}
	f := newStandaloneBarrierFixture(t)
	f.node.err = refused
	create := &CreateLogRequest{LogRef: barrierTenantRef, Origin: "example.test/vault/events", SigningKeyType: vlog.SignatureEd25519}
	if _, err := f.svc.CreateLog(f.ctx, create); !errors.Is(err, refused) {
		t.Fatalf("CreateLog whose feature cannot be recorded = %v, want the ledger's error", err)
	}
	listed, err := f.svc.ListLogs(f.ctx, &ListLogsRequest{Database: barrierTenantRef.Database})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs after the refusal = %+v, %v; want no log", listed, err)
	}
	if len(f.node.recorded) != 0 {
		t.Fatalf("a read recorded %v", f.node.recorded)
	}

	f.node.err = nil
	f.createAndAppend(t, [][]byte{[]byte("one")})
	for _, got := range f.node.recorded {
		if got != featuregate.VerifiableLogData {
			t.Fatalf("recorded %v, want only %s", f.node.recorded, featuregate.VerifiableLogData)
		}
	}
	if len(f.node.recorded) == 0 {
		t.Fatalf("the first write recorded nothing, want %s", featuregate.VerifiableLogData)
	}
}

// A barrier database's logs are in its parent's group: a write records
// verifiable-log data through that group's host first, and one whose record
// fails leaves no log.
func TestLogService_BarrierDatabaseWriteRecordsLogData(t *testing.T) {
	mgr := newBarrierDatabaseManager(t, t.TempDir())
	refused := &featuregate.LedgerError{Op: "write", Path: "ledger", Err: errors.New("read-only")}
	host := &dataFeatureHost{mockHost: newFenceGroup(t).host(t), err: refused}
	svc, err := NewLogService(LogServiceConfig{Resolver: &fixedShardResolver{host: host, shardID: 1}, Databases: mgr})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	mgr.SetLogReclaimer(svc.(*logService))
	create := &CreateLogRequest{LogRef: LogRef{Database: "secure", Log: "events"}, Origin: "acme/secure/events", SigningKeyType: vlog.SignatureEd25519}
	if _, err := svc.CreateLog(acmeCtx(), create); !errors.Is(err, refused) {
		t.Fatalf("CreateLog whose feature cannot be recorded = %v, want the ledger's error", err)
	}
	listed, err := svc.ListLogs(acmeCtx(), &ListLogsRequest{Database: "secure"})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs after the refusal = %+v, %v; want no log", listed, err)
	}

	host.err = nil
	if _, err := svc.CreateLog(acmeCtx(), create); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if len(host.recorded) == 0 || host.recorded[0] != featuregate.VerifiableLogData {
		t.Fatalf("the first write recorded %v, want %s", host.recorded, featuregate.VerifiableLogData)
	}
}

func TestLogService_SealedStandaloneBarrierTenantRefuses(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.createAndAppend(t, [][]byte{[]byte("one"), []byte("two"), []byte("three")})
	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("sealed")}}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Append on a sealed barrier = %v, want tenant.ErrTenantSealed", err)
	}
	if _, err := f.svc.Head(f.ctx, &HeadRequest{LogRef: barrierTenantRef}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Head on a sealed barrier = %v, want tenant.ErrTenantSealed", err)
	}
	if s := f.route.barriers["vault"]; s == nil || s.logs.chain != nil {
		t.Fatalf("store %v keeps its chain across the seal", s)
	}
	ctx := context.Background()
	if err := f.reg.UnsealTenant(ctx, "vault", seal.MustCredentials(ctx, []byte(barrierTenantPass))); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	if size := f.headSize(t); size != 3 {
		t.Fatalf("head size after unseal = %d, want 3", size)
	}
	appended, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("four")}})
	if err != nil || appended.FirstIndex != 3 {
		t.Fatalf("Append after unseal = %+v, %v; want first index 3", appended, err)
	}
	if size := f.headSize(t); size != 4 {
		t.Fatalf("head size = %d, want 4", size)
	}
}

// fencingBarrierResolver is a standaloneBarrierResolver whose log store
// admits operations as the tenant-host registry's home gate does: refused
// while fenced, and counted in flight until released.
type fencingBarrierResolver struct {
	standaloneBarrierResolver
	fenced   bool
	admitted int
	inflight int
}

var errLogFenced = errors.New("tenant migration in progress")

func (r *fencingBarrierResolver) AdmitTenantLog(tenantID string) (func(), error) {
	if tenantID != "vault" {
		return nil, errors.New("admitted a tenant other than vault: " + tenantID)
	}
	if r.fenced {
		return nil, errLogFenced
	}
	r.admitted++
	r.inflight++
	return func() { r.inflight-- }, nil
}

// TestLogService_StandaloneBarrierLogOpsPassTheHomeGate pins that every read
// and write of a barrier tenant's standalone log store is admitted through
// the source's LogStoreAdmission and released when it ends, and that a
// fenced gate (an encryption migration) refuses them with its error.
func TestLogService_StandaloneBarrierLogOpsPassTheHomeGate(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	gate := &fencingBarrierResolver{standaloneBarrierResolver: standaloneBarrierResolver{f: f}}
	svc, err := NewLogService(LogServiceConfig{Resolver: gate, Databases: noDatabases(t)})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	f.svc, f.route = svc, svc.(*logService).route
	f.createAndAppend(t, [][]byte{[]byte("one"), []byte("two")})
	if size := f.headSize(t); size != 2 {
		t.Fatalf("head size = %d, want 2", size)
	}
	if gate.admitted == 0 || gate.inflight != 0 {
		t.Fatalf("gate admitted %d, %d still in flight; want admissions, all released", gate.admitted, gate.inflight)
	}
	gate.fenced = true
	if _, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("fenced")}}); !errors.Is(err, errLogFenced) {
		t.Fatalf("Append through a fenced gate = %v, want the gate's error", err)
	}
	if _, err := f.svc.Head(f.ctx, &HeadRequest{LogRef: barrierTenantRef}); !errors.Is(err, errLogFenced) {
		t.Fatalf("Head through a fenced gate = %v, want the gate's error", err)
	}
	gate.fenced = false
	if size := f.headSize(t); size != 2 {
		t.Fatalf("head size after the fence lifts = %d, want 2", size)
	}
}

// A sealed standalone barrier refuses a create or a rotation before the
// signer provider is asked for a key.
func TestLogService_SealedStandaloneBarrierTenantMintsNoKey(t *testing.T) {
	hsm := newHSMProvider()
	f := newStandaloneBarrierFixtureWithSigners(t, hsm)
	if _, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: barrierTenantRef, Origin: "vault/ledger/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	minted := len(hsm.created)
	other := LogRef{Database: barrierTenantRef.Database, Log: "other"}
	if _, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: other, Origin: "vault/ledger/other", SigningKeyType: vlog.SignatureEd25519}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("CreateLog on a sealed barrier = %v, want tenant.ErrTenantSealed", err)
	}
	if _, err := f.svc.RotateKey(f.ctx, &RotateKeyRequest{LogRef: barrierTenantRef, SigningKeyType: vlog.SignatureEd25519}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("RotateKey on a sealed barrier = %v, want tenant.ErrTenantSealed", err)
	}
	if len(hsm.created) != minted {
		t.Fatalf("the provider minted %d keys for refused requests", len(hsm.created)-minted)
	}
}

func TestLogService_RecycledStandaloneBarrierDropsTheChain(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.createAndAppend(t, [][]byte{[]byte("one")})
	before := f.route.barriers["vault"]
	if before == nil || before.logs.chain == nil {
		t.Fatalf("store %v holds no chain after an append", before)
	}
	if err := f.reg.RemoveTenant("vault"); err != nil {
		t.Fatalf("RemoveTenant: %v", err)
	}
	f.registerVault(t)
	// The new barrier holds no log: an append must not continue the old
	// barrier's chain.
	if _, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("two")}}); err == nil {
		t.Fatal("Append on the recycled barrier succeeded; want the log absent")
	}
	after := f.route.barriers["vault"]
	if after == nil || after == before {
		t.Fatalf("store after recycle = %p, before = %p; want a fresh store", after, before)
	}
	f.createAndAppend(t, [][]byte{[]byte("fresh")})
	if size := f.headSize(t); size != 1 {
		t.Fatalf("head size on the recycled barrier = %d, want 1", size)
	}
}

// TestLogService_ForgetTenantLogsReleasesTheStandaloneStore proves DELETE
// TENANT's eviction drops the standalone barrier tenant's log store, chain
// and staged bodies included, and that a later write builds a fresh one.
func TestLogService_ForgetTenantLogsReleasesTheStandaloneStore(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.createAndAppend(t, [][]byte{[]byte("one")})
	before := f.route.barriers["vault"]
	if before == nil {
		t.Fatal("no store for vault after an append")
	}
	forgetter, ok := f.svc.(interface{ ForgetTenantLogs(string) })
	if !ok {
		t.Fatalf("%T has no ForgetTenantLogs", f.svc)
	}
	forgetter.ForgetTenantLogs("vault")
	if s, held := f.route.barriers["vault"]; held {
		t.Fatalf("store %p still held after ForgetTenantLogs", s)
	}
	if _, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("two")}}); err != nil {
		t.Fatalf("Append after ForgetTenantLogs: %v", err)
	}
	after := f.route.barriers["vault"]
	if after == nil || after == before {
		t.Fatalf("store after forget = %p, before = %p; want a fresh store", after, before)
	}
	if size := f.headSize(t); size != 2 {
		t.Fatalf("head size after forget = %d, want 2 (the log persists on the barrier)", size)
	}
}

// TestLogService_FailedTenantLogStoreLookupEvicts proves a tenant whose
// store lookup fails (its barrier removed) no longer keeps the store built
// for it.
func TestLogService_FailedTenantLogStoreLookupEvicts(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.createAndAppend(t, [][]byte{[]byte("one")})
	if f.route.barriers["vault"] == nil {
		t.Fatal("no store for vault after an append")
	}
	if err := f.reg.RemoveTenant("vault"); err != nil {
		t.Fatalf("RemoveTenant: %v", err)
	}
	if _, err := f.svc.Append(f.ctx, &AppendRequest{LogRef: barrierTenantRef, Entries: [][]byte{[]byte("two")}}); err == nil {
		t.Fatal("Append on a removed barrier succeeded; want the lookup refused")
	}
	if s, held := f.route.barriers["vault"]; held {
		t.Fatalf("store %p still held after a failed lookup", s)
	}
}

// migrateVault replaces vault's registered barrier the way an encryption
// migration's commit does (seal.BarrierRegistry.ReplaceTenantBarrier):
// the registry then holds a new, initialized barrier over its own backend,
// and the old one stays unsealed.
func (f *standaloneBarrierFixture) migrateVault(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	b, _ := newTestSoftwareBarrier(t)
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte(barrierTenantPass))); err != nil {
		t.Fatalf("Initialize the replacement barrier: %v", err)
	}
	if err := f.reg.ReplaceTenantBarrier("vault", seal.WrapTenantBarrier("vault", b)); err != nil {
		t.Fatalf("ReplaceTenantBarrier: %v", err)
	}
}

// A create that resolved its standalone store before an encryption
// migration replaced the tenant barrier, and proposes after, is refused
// with ErrLogStoreReplaced and writes nothing through the old barrier; the
// caller's retry lands on the replacement barrier.
func TestLogService_StandaloneBarrierCreateAcrossMigrationRefusesTheReplacedBarrier(t *testing.T) {
	signers := newPausingSigners()
	f := newStandaloneBarrierFixtureWithSigners(t, signers)
	ctx := context.Background()
	before, err := f.backend.List(ctx, "")
	if err != nil {
		t.Fatalf("List the old backend: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: barrierTenantRef, Origin: "vault/ledger/events", SigningKeyType: vlog.SignatureEd25519})
		done <- err
	}()
	<-signers.entered
	f.migrateVault(t)
	close(signers.release)
	if err := <-done; !errors.Is(err, ErrLogStoreReplaced) {
		t.Fatalf("CreateLog across the migration = %v, want ErrLogStoreReplaced", err)
	}
	after, err := f.backend.List(ctx, "")
	if err != nil || len(after) != len(before) {
		t.Fatalf("the old barrier's backend holds %d keys (%v), had %d: the create wrote through the replaced barrier", len(after), err, len(before))
	}
	f.createAndAppend(t, [][]byte{[]byte("after-migration")})
	if size := f.headSize(t); size != 1 {
		t.Fatalf("head size on the replacement barrier = %d, want 1", size)
	}
}

// TestLogService_DropDatabaseLogsOnAStandaloneBarrierReclaimsEveryLog proves
// a dropped database's logs on a barrier tenant's standalone store are
// deleted: its logs no longer list, the old log reads as not found, a second
// reclaim finds nothing left, and a database recreated under the same name
// starts its log again at index 0.
func TestLogService_DropDatabaseLogsOnAStandaloneBarrierReclaimsEveryLog(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.createAndAppend(t, [][]byte{[]byte("one"), []byte("two")})
	second := LogRef{Database: barrierTenantRef.Database, Log: "second"}
	if _, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: second, Origin: "example.test/vault/second", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog second: %v", err)
	}
	if err := f.svc.(*logService).DropDatabaseLogs(f.ctx, "vault", barrierTenantRef.Database, ""); err != nil {
		t.Fatalf("DropDatabaseLogs: %v", err)
	}
	listed, err := f.svc.ListLogs(f.ctx, &ListLogsRequest{Database: barrierTenantRef.Database})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs after the drop = %+v, %v; want none", listed, err)
	}
	var notFound *vlog.LogNotFoundError
	if _, err := f.svc.Head(f.ctx, &HeadRequest{LogRef: barrierTenantRef}); !errors.As(err, &notFound) {
		t.Fatalf("Head of the dropped log = %v; want LogNotFoundError", err)
	}
	if err := f.svc.(*logService).DropDatabaseLogs(f.ctx, "vault", barrierTenantRef.Database, ""); err != nil {
		t.Fatalf("DropDatabaseLogs of an already reclaimed database: %v", err)
	}
	f.createAndAppend(t, [][]byte{[]byte("fresh")})
	if size := f.headSize(t); size != 1 {
		t.Fatalf("head size of the recreated log = %d, want 1", size)
	}
}

// unbatchedKVStore hides every capability of its store but KVStore.
type unbatchedKVStore struct{ kvstore.KVStore }

func TestLogService_StandaloneBarrierStoreWithoutAtomicBatchRefuses(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	f.wrap = func(kv kvstore.KVStore) kvstore.KVStore { return unbatchedKVStore{kv} }
	_, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: barrierTenantRef, Origin: "example.test/vault/events", SigningKeyType: vlog.SignatureEd25519})
	if !errors.Is(err, errBarrierLogStoreNotAtomic) {
		t.Fatalf("CreateLog over an unbatched store = %v, want errBarrierLogStoreNotAtomic", err)
	}
	tb, err := f.reg.GetTenant("vault")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if keys, err := tb.List(context.Background(), barrierLogPrefix); err != nil || len(keys) != 0 {
		t.Fatalf("List(%s) = %v, %v; want nothing written", barrierLogPrefix, keys, err)
	}
}

// homeGroupSource is a LogGroupSource with no standalone store.
type homeGroupSource struct{}

func (homeGroupSource) TenantHomeGroup(context.Context, string) (Host, uint64, error) {
	return nil, 7, nil
}

// barrierStoreGroupSource is a LogGroupSource that is a LogBarrierStoreSource.
type barrierStoreGroupSource struct {
	homeGroupSource
	tenantID string
}

func (s *barrierStoreGroupSource) TenantLogStore(_ context.Context, tenantID string) (LogBarrier, kvstore.KVStore, error) {
	s.tenantID = tenantID
	return nil, nil, errors.New("served")
}

func TestSystemShardAuditResolver_TenantLogStoreForwardsToItsGroups(t *testing.T) {
	ctx := context.Background()
	var unavailable *BarrierStoreUnavailableError
	if _, _, err := NewSystemShardLogResolver(nil, 1, nil, homeGroupSource{}).TenantLogStore(ctx, "vault"); !errors.As(err, &unavailable) || unavailable.TenantID != "vault" {
		t.Fatalf("TenantLogStore without a store source = %v, want BarrierStoreUnavailableError for vault", err)
	}
	if _, _, err := NewSystemShardLogResolver(nil, 1, nil, nil).TenantLogStore(ctx, "vault"); !errors.As(err, &unavailable) {
		t.Fatalf("TenantLogStore without groups = %v, want BarrierStoreUnavailableError", err)
	}
	src := &barrierStoreGroupSource{}
	if _, _, err := NewSystemShardLogResolver(nil, 1, nil, src).TenantLogStore(ctx, "vault"); err == nil || err.Error() != "served" || src.tenantID != "vault" {
		t.Fatalf("TenantLogStore = %v (asked for %q), want the source's answer for vault", err, src.tenantID)
	}
}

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

// TestLogService_ReadsTheAuditInstance pins that a caller holding the log
// surface reads its own tenant's audit instance (system/audit) like any named
// log: the head names the leaves appended since the switch and an inclusion
// proof of each verifies against it.
func TestLogService_ReadsTheAuditInstance(t *testing.T) {
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	var events [][]byte
	for i := range 3 {
		ev := fixedAuditEvent("acme")
		ev.Action = []string{"a", "b", "c"}[i]
		body, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, body)
	}
	if _, err := audit.ChainOn(vlog.NewChain()).AppendToInstance(store, "acme", events); err != nil {
		t.Fatalf("AppendToInstance: %v", err)
	}

	var routed []vlog.LogID
	svc := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
		switch r := q.(type) {
		case vlog.HeadRequest:
			routed = append(routed, r.ID)
		case vlog.InclusionRequest:
			routed = append(routed, r.ID)
		}
		return vlog.Read(store, q.(vlog.Request))
	}), nil)
	ref := LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}

	head, err := svc.Head(acmeCtx(), &HeadRequest{LogRef: ref})
	if err != nil || head.Head.Size != 3 {
		t.Fatalf("Head = %+v, %v; want 3 leaves", head, err)
	}
	leaves, err := vlog.Get(store, vlog.AuditLogID("acme"), 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, leaf := range leaves {
		resp, err := svc.ProveInclusion(acmeCtx(), &InclusionRequest{LogRef: ref, Index: leaf.Index, Size: head.Head.Size})
		if err != nil {
			t.Fatalf("ProveInclusion(%d): %v", leaf.Index, err)
		}
		if err := proof.VerifyInclusion(rfc6962.DefaultHasher, leaf.Index, head.Head.Size,
			rfc6962.DefaultHasher.HashLeaf(leaf.Body), resp.Hashes, head.Head.Root); err != nil {
			t.Fatalf("VerifyInclusion(%d): %v", leaf.Index, err)
		}
	}
	for _, id := range routed {
		if id != vlog.AuditLogID("acme") {
			t.Fatalf("read routed to %v, want the caller's own audit instance", id)
		}
	}
}

// barrierHomeGroup is a barrier tenant's home group: a state-machine-backed
// host that applies every OpVerifiableLog command with the same
// statemachine.ApplyVerifiableLog both state-machine families run, over one
// store and one vlog.Chain, and answers vlog reads from that store.
func barrierHomeGroup(t *testing.T) *perFeatureHost {
	t.Helper()
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	logs := vlog.NewChain()
	inner := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			if len(cmd) == 0 || cmd[0] != protocol.OpVerifiableLog {
				t.Fatalf("home group got opcode %v, want OpVerifiableLog", cmd)
			}
			logs.BeginUpdate()
			return statemachine.ApplyVerifiableLog(logs, store, store, cmd[1:])
		},
		syncReadFn: func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
			req, ok := q.(vlog.Request)
			if !ok {
				t.Fatalf("home group read %T, want a vlog.Request", q)
			}
			return vlog.Read(store, req)
		},
	}
	return &perFeatureHost{mockHost: inner, on: map[feature.Feature]bool{
		featuregate.AuditAppend:        true,
		featuregate.VerifiableLog:      true,
		featuregate.VerifiableLogKeys:  true,
		featuregate.VerifiableLogAudit: true,
	}}
}

// untouchedSystemShard is the system shard a barrier tenant's audit trail
// must never reach: it counts every proposal and read.
func untouchedSystemShard() (*mockHost, *int) {
	calls := 0
	return &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			calls++
			return sm.Result{}, nil
		},
		syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) {
			calls++
			return nil, nil
		},
	}, &calls
}

// TestLogService_ReadsABarrierTenantsAuditInstanceWhereItsLoggerWrites: the
// replicated audit logger writes a barrier tenant's events to the system
// shard, as on main, and the log service reads, lists and proves the audit
// instance through the same audit resolver, so the head and proof it serves
// are of the records the logger wrote; the tenant's home group is never
// consulted for its audit trail.
func TestLogService_ReadsABarrierTenantsAuditInstanceWhereItsLoggerWrites(t *testing.T) {
	system := barrierHomeGroup(t)
	home, homeCalls := untouchedSystemShard()
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"vault": {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	auditResolver := NewSystemShardAuditResolver(system, 1, lookup)
	logResolver := NewSystemShardLogResolver(system, 1, lookup,
		&fakeLogGroups{host: home, homes: map[string]uint64{"vault": 9}})
	logger := NewReplicatedLogger(auditResolver)
	ctx := tenant.WithTenantID(context.Background(), "vault")
	for _, action := range []string{"a", "b"} {
		ev := fixedAuditEvent("vault")
		ev.Action = action
		if err := logger.Emit(ctx, ev); err != nil {
			t.Fatalf("Emit(%s): %v", action, err)
		}
	}

	svc, err := NewLogService(LogServiceConfig{Resolver: logResolver, AuditResolver: auditResolver, Databases: noDatabases(t)})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ref := LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}
	head, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
	if err != nil || head.Head.Size != 2 {
		t.Fatalf("Head = %+v, %v; want the 2 audited events", head, err)
	}
	got, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref, From: 1, Limit: 1})
	if err != nil || len(got.Entries) != 1 || got.Entries[0].Index != 1 {
		t.Fatalf("GetEntries(1) = %+v, %v; want entry 1", got, err)
	}
	leaf := got.Entries[0]
	resp, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: ref, Index: leaf.Index, Size: head.Head.Size})
	if err != nil {
		t.Fatalf("ProveInclusion: %v", err)
	}
	if err := proof.VerifyInclusion(rfc6962.DefaultHasher, leaf.Index, head.Head.Size,
		rfc6962.DefaultHasher.HashLeaf(leaf.Body), resp.Hashes, head.Head.Root); err != nil {
		t.Fatalf("VerifyInclusion: %v", err)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("forged")}}); !errors.As(err, new(*vlog.ReservedLogError)) {
		t.Fatalf("Append(audit) = %v, want *vlog.ReservedLogError", err)
	}
	if *homeCalls != 0 {
		t.Fatalf("the home group saw %d audit calls, want none: the logger writes the system shard", *homeCalls)
	}
	// Listing the system database also reads the home group, which holds
	// the tenant's other system logs; the audit log comes from the shard.
	home.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return []vlog.LogID{{TenantID: "vault", Database: vlog.AuditDatabase, Log: "releases"}}, nil
	}
	listed, err := svc.ListLogs(ctx, &ListLogsRequest{Database: vlog.AuditDatabase})
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	if !slices.Contains(listed.Logs, vlog.AuditLogID("vault")) || len(listed.Logs) != 2 {
		t.Fatalf("ListLogs = %v, want %v and system/releases", listed.Logs, vlog.AuditLogID("vault"))
	}
}

// TestLogService_SealedBarrierTenantKeepsItsAuditTrailOnTheSystemShard: as
// on main, a barrier tenant's audit trail is on the system shard, outside
// its barrier, so sealing the barrier neither loses an audit event nor
// hides the trail; the tenant's own logs, in its home group, refuse with
// tenant.ErrTenantSealed.
func TestLogService_SealedBarrierTenantKeepsItsAuditTrailOnTheSystemShard(t *testing.T) {
	system := barrierHomeGroup(t)
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"vault": {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	auditResolver := NewSystemShardAuditResolver(system, 1, lookup)
	logResolver := NewSystemShardLogResolver(system, 1, lookup,
		&fakeLogGroups{sealed: map[string]bool{"vault": true}})
	logger := NewReplicatedLogger(auditResolver)
	ctx := tenant.WithTenantID(context.Background(), "vault")
	if err := logger.Emit(ctx, fixedAuditEvent("vault")); err != nil {
		t.Fatalf("Emit = %v, want the event on the system shard", err)
	}
	svc, err := NewLogService(LogServiceConfig{Resolver: logResolver, AuditResolver: auditResolver, Databases: noDatabases(t)})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ref := LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}
	if head, err := svc.Head(ctx, &HeadRequest{LogRef: ref}); err != nil || head.Head.Size != 1 {
		t.Fatalf("Head(audit) = %+v, %v; want the 1 audited event", head, err)
	}
	own := LogRef{Database: "orders", Log: "ledger"}
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: own}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Head(own log) = %v, want tenant.ErrTenantSealed", err)
	}
}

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

// countingKV counts the body reads of its store, refuses Get or List with
// a set error, and records whether anything scanned it (an eager read of
// every value).
type countingKV struct {
	kvstore.KVStore
	gets    int
	getErr  error
	listErr error
	scanned bool
}

func (c *countingKV) Get(ctx context.Context, key string) ([]byte, error) {
	c.gets++
	if c.getErr != nil {
		return nil, c.getErr
	}
	return c.KVStore.Get(ctx, key)
}

func (c *countingKV) List(ctx context.Context, prefix string) ([]string, error) {
	if c.listErr != nil {
		return nil, c.listErr
	}
	return c.KVStore.List(ctx, prefix)
}

func (c *countingKV) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	c.scanned = true
	return c.KVStore.Scan(ctx, prefix, fn)
}

// newCountingBarrierReader seeds a memory store with log records a, b1,
// b2, b3, c and z, each holding "body-<key>".
func newCountingBarrierReader(t *testing.T) (barrierKVReader, *countingKV) {
	t.Helper()
	ctx := context.Background()
	mem := kvstore.NewMemoryKVStore()
	for _, k := range []string{"z", "b3", "a", "b1", "c", "b2"} {
		if err := mem.Put(ctx, barrierLogKey([]byte(k)), []byte("body-"+k)); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
	}
	kv := &countingKV{KVStore: mem}
	return barrierKVReader{ctx: ctx, kv: kv}, kv
}

var bBounds = &storage.IteratorOptions{LowerBound: []byte("b"), UpperBound: []byte("c")}

func TestBarrierKVReader_IteratorReadsBodiesOnDemand(t *testing.T) {
	r, kv := newCountingBarrierReader(t)
	it := r.NewIterator(bBounds)
	defer it.Close()
	var got []string
	for ok := it.SeekToFirst(); ok; ok = it.Next() {
		got = append(got, string(it.Key()))
	}
	if len(got) != 3 || got[0] != "b1" || got[1] != "b2" || got[2] != "b3" {
		t.Fatalf("keys = %q, want [b1 b2 b3]", got)
	}
	if kv.gets != 0 || kv.scanned {
		t.Fatalf("walking keys read %d bodies (scanned %v); want none", kv.gets, kv.scanned)
	}
	if !it.Seek([]byte("b2")) || string(it.Key()) != "b2" {
		t.Fatalf("Seek(b2) at %q, want b2", it.Key())
	}
	if v := it.Value(); string(v) != "body-b2" || kv.gets != 1 {
		t.Fatalf("Value at b2 = %q after %d Gets, want body-b2 after 1", v, kv.gets)
	}
	if v := it.Value(); string(v) != "body-b2" || kv.gets != 1 {
		t.Fatalf("second Value at b2 = %q after %d Gets, want the cached body", v, kv.gets)
	}
	if !it.Seek([]byte("b3")) || string(it.Key()) != "b3" {
		t.Fatalf("Seek(b3) at %q, want b3", it.Key())
	}
	if !it.Prev() || string(it.Key()) != "b2" {
		t.Fatalf("Prev at %q, want b2", it.Key())
	}
	if !it.SeekToLast() || string(it.Key()) != "b3" {
		t.Fatalf("SeekToLast at %q, want b3", it.Key())
	}
	if it.Next() || it.Valid() || it.Key() != nil || it.Value() != nil {
		t.Fatal("Next past the last key stayed valid")
	}
	if it.Seek([]byte("b4")) {
		t.Fatalf("Seek(b4) at %q, want past the end", it.Key())
	}
	if kv.gets != 1 || kv.scanned || it.Error() != nil {
		t.Fatalf("iterator read %d bodies (scanned %v, err %v); want 1, no scan, no error", kv.gets, kv.scanned, it.Error())
	}
}

func TestBarrierKVReader_IteratorFaults(t *testing.T) {
	r, kv := newCountingBarrierReader(t)
	kv.listErr = errors.New("list refused")
	it := r.NewIterator(bBounds)
	if it.SeekToFirst() || it.Valid() || !errors.Is(it.Error(), kv.listErr) {
		t.Fatalf("iterator over a failed listing: valid %v, error %v; want invalid with the list error", it.Valid(), it.Error())
	}

	kv.listErr = nil
	kv.getErr = errors.New("get refused")
	it = r.NewIterator(bBounds)
	if !it.SeekToFirst() {
		t.Fatalf("SeekToFirst = false (%v), want b1", it.Error())
	}
	if v := it.Value(); v != nil || it.Valid() || !errors.Is(it.Error(), kv.getErr) {
		t.Fatalf("Value over a failed Get = %q, valid %v, error %v; want nil, invalid, the get error", v, it.Valid(), it.Error())
	}
	if it.SeekToFirst() || it.Seek([]byte("b")) || it.Next() || it.Prev() || it.SeekToLast() {
		t.Fatal("a positioning call succeeded after a Get error")
	}

	it = r.NewIterator(&storage.IteratorOptions{Reverse: true})
	if !errors.Is(it.Error(), errReverseUnsupported) {
		t.Fatalf("Reverse iterator error = %v, want errReverseUnsupported", it.Error())
	}
}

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

// countingKeyProvider counts the keys a log service asks it to mint.
type countingKeyProvider struct {
	staticSignerProvider
	creates int
}

func (p *countingKeyProvider) CreateKey(ctx context.Context, req vlog.CreateKeyRequest) (vlog.CreatedKey, error) {
	p.creates++
	return p.staticSignerProvider.CreateKey(ctx, req)
}

// auditNameRef names a tenant's system/audit log.
var auditNameRef = LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}

// TestLogService_CreateLog_RefusesTheAuditName: the audit name belongs to
// the audit instance, so a public create of system/audit is refused before
// a key is minted or a command proposed, with or without a signing key.
func TestLogService_CreateLog_RefusesTheAuditName(t *testing.T) {
	for name, keyType := range map[string]vlog.SignatureType{
		"without a signing key": "",
		"with a signing key":    vlog.SignatureEd25519,
	} {
		t.Run(name, func(t *testing.T) {
			host, cmds := recordingHost(sm.Result{})
			keys := &countingKeyProvider{staticSignerProvider: staticSignerProvider{created: vlog.CreatedKey{Ref: "hsm:1", Public: newHSMProviderKey(t)}}}
			svc := newTestLogService(t, host, keys)
			_, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: auditNameRef, Origin: "o", SigningKeyType: keyType})
			var reserved *vlog.ReservedLogError
			if !errors.As(err, &reserved) || reserved.ID != vlog.AuditLogID("acme") {
				t.Fatalf("err = %v, want ReservedLogError for acme/system/audit", err)
			}
			if keys.creates != 0 {
				t.Fatalf("a refused create minted %d keys", keys.creates)
			}
			if len(*cmds) != 0 {
				t.Fatalf("a refused create proposed %d commands", len(*cmds))
			}
		})
	}
}

// TestLogService_Append_LegacyAuditNameLogStaysWritable: a plain log created
// under system/audit before the audit instance existed has a descriptor
// without Audit; it keeps its own entries, so a client's append to it is
// proposed as to any named log.
func TestLogService_Append_LegacyAuditNameLogStaysWritable(t *testing.T) {
	host, cmds := recordingHost(sm.Result{Value: 3})
	host.syncReadFn = func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
		if r, ok := q.(vlog.DescriptorRequest); ok && r.ID == vlog.AuditLogID("acme") {
			return &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256}, nil
		}
		return nil, errors.New("unexpected read")
	}
	svc := newTestLogService(t, host, nil)
	resp, err := svc.Append(acmeCtx(), &AppendRequest{LogRef: auditNameRef, Entries: [][]byte{[]byte("own")}})
	if err != nil || resp.FirstIndex != 3 || resp.Count != 1 {
		t.Fatalf("Append = %+v, %v; want first index 3, count 1", resp, err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("Append proposed %d commands, want 1", len(*cmds))
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	id, entries, err := protocol.DecodeVerifiableLogAppend(tenantID, body)
	if err != nil || id != vlog.AuditLogID("acme") || len(entries) != 1 || string(entries[0]) != "own" {
		t.Fatalf("decoded append = %v %q, %v; want the legacy log's entry", id, entries, err)
	}
}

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

// TestDatabaseService_DropOfADedicatedTenantNeedsNoLogWork pins that a
// volume- or raft-isolated tenant, which has no verifiable logs (the log
// resolver refuses it with DedicatedTenantAuditNotSupportedError), drops its
// database through the wired log service without touching any shard, and
// placement teardown runs to completion (DropCommitted, then removal).
func TestDatabaseService_DropOfADedicatedTenantNeedsNoLogWork(t *testing.T) {
	for _, info := range []*tenant.TenantInfo{
		{ID: "vt", IsolationType: tenant.IsolationVolume},
		{ID: "rt", IsolationType: tenant.IsolationRaft},
	} {
		t.Run(string(info.IsolationType), func(t *testing.T) {
			f := &fakeReplicaQuota{q: &quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}}
			dbs, store := newPlacementDatabaseService(t, info, f, healthyNodes("n1"))
			svc := dbs.(*DatabaseService)
			shard, calls := untouchedSystemShard()
			lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{info.ID: info}}
			resolver := NewSystemShardAuditResolver(shard, 1, lookup)
			logs, err := NewLogService(LogServiceConfig{Resolver: resolver, AuditResolver: resolver, Databases: noDatabases(t)})
			if err != nil {
				t.Fatalf("NewLogService: %v", err)
			}
			svc.SetLogReclaimer(logs.(LogReclaimer))
			ctx := tenant.WithTenantID(context.Background(), info.ID)
			cfg := testDBConfig("orders")
			cfg.Replicas = 1
			if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			if err := svc.DropForTenant(ctx, "orders"); err != nil {
				t.Fatalf("DropForTenant = %v, want success: the tenant has no logs to reclaim", err)
			}
			if _, err := svc.Get("orders"); err == nil {
				t.Fatal("the database survived its drop")
			}
			if _, err := store.Get(ctx, info.ID, "orders"); !errors.Is(err, placement.ErrPlacementNotFound) {
				t.Fatalf("placement after the drop = %v, want ErrPlacementNotFound (teardown committed)", err)
			}
			if *calls != 0 {
				t.Fatalf("the system shard saw %d calls, want none", *calls)
			}
		})
	}
}

// TestLogService_Append_RefusesTheHomeGroupAuditInstance: a barrier tenant
// whose audit chain routes to its home group has its audit instance there,
// and a public append to system/audit is refused there too, with nothing
// proposed to either group.
func TestLogService_Append_RefusesTheHomeGroupAuditInstance(t *testing.T) {
	system := newChainShard(0, auditActive())
	homeInner, homeCmds := recordingHost(sm.Result{Value: 1})
	homeInner.syncReadFn = func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
		if r, ok := q.(vlog.DescriptorRequest); ok && r.ID == vlog.AuditLogID("widgets") {
			return &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Audit: true}, nil
		}
		return nil, errors.New("unexpected read")
	}
	homes := &fakeHomeGroups{host: &perFeatureHost{mockHost: homeInner, on: auditActive()}}
	logs := NewSystemShardLogResolver(system.host, 1, isolatedTenantsLookup(), nil)
	logs.SetHomeGroupSource(homes, newMemRouteStore())
	svc, err := NewLogService(LogServiceConfig{Resolver: logs, Databases: noDatabases(t), Signers: &staticSignerProvider{}})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := tenant.WithTenantID(context.Background(), "widgets")
	_, err = svc.Append(ctx, &AppendRequest{LogRef: auditNameRef, Entries: [][]byte{[]byte("forged")}})
	var reserved *vlog.ReservedLogError
	if !errors.As(err, &reserved) || reserved.ID != vlog.AuditLogID("widgets") {
		t.Fatalf("Append = %v, want ReservedLogError for widgets/system/audit", err)
	}
	if len(homes.asked) == 0 {
		t.Fatal("the audit instance was not read from the home group")
	}
	if len(*homeCmds) != 0 || len(*system.cmds) != 0 {
		t.Fatalf("a refused append proposed: home %d, system %d", len(*homeCmds), len(*system.cmds))
	}
}
