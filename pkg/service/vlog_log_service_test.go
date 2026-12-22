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

//go:build qrdb_vlog

package service

import (
	"bytes"
	"context"
	"crypto"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/transparency-dev/merkle/proof"
	"github.com/transparency-dev/merkle/rfc6962"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// staticSignerProvider hands out one signer, or fails.
type staticSignerProvider struct {
	signer    vlog.HeadSigner
	err       error
	asked     []vlog.HeadSignerRequest
	created   vlog.CreatedKey
	createErr error
}

func (p *staticSignerProvider) CreateKey(context.Context, vlog.CreateKeyRequest) (vlog.CreatedKey, error) {
	return p.created, p.createErr
}

func (p *staticSignerProvider) HeadSigner(_ context.Context, req vlog.HeadSignerRequest) (vlog.HeadSigner, error) {
	p.asked = append(p.asked, req)
	return p.signer, p.err
}

var _ vlog.HeadSignerProvider = (*staticSignerProvider)(nil)

// hsmProvider is a HeadSignerProvider whose keys never leave it -- the shape
// of a hardware or KMS provider a composer passes in: CreateKey answers its
// own reference and the public key, never a Record, so go-qrdb stores no key.
type hsmProvider struct {
	keys    map[string]vlog.SigningKey
	created []vlog.CreateKeyRequest
	asked   []vlog.HeadSignerRequest
}

var _ vlog.HeadSignerProvider = (*hsmProvider)(nil)

func newHSMProvider() *hsmProvider { return &hsmProvider{keys: map[string]vlog.SigningKey{}} }

func (p *hsmProvider) CreateKey(_ context.Context, req vlog.CreateKeyRequest) (vlog.CreatedKey, error) {
	p.created = append(p.created, req)
	k, err := vlog.GenerateSigningKey(req.Type, req.Version)
	if err != nil {
		return vlog.CreatedKey{}, err
	}
	signer, _, err := k.Signer()
	if err != nil {
		return vlog.CreatedKey{}, err
	}
	ref := "hsm:" + strconv.FormatUint(uint64(req.Version), 10)
	p.keys[ref] = k
	return vlog.CreatedKey{Ref: ref, Public: signer.Public()}, nil
}

func (p *hsmProvider) HeadSigner(_ context.Context, req vlog.HeadSignerRequest) (vlog.HeadSigner, error) {
	p.asked = append(p.asked, req)
	k, ok := p.keys[req.KeyRef]
	if !ok {
		return nil, &vlog.KeyNotFoundError{Version: req.KeyVersion}
	}
	return vlog.NewSoftwareHeadSigner(vlog.LogID{TenantID: req.TenantID, Database: req.Database, Log: req.Log}.String(), k)
}

// hsmKey creates a key in p for the test log and answers the descriptor's
// record of it.
func hsmKey(t *testing.T, p *hsmProvider, version uint32) vlog.HeadKey {
	t.Helper()
	req := vlog.CreateKeyRequest{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log, Type: vlog.SignatureEd25519, Version: version}
	created, err := p.CreateKey(context.Background(), req)
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	key, err := created.HeadKey(req)
	if err != nil {
		t.Fatalf("HeadKey: %v", err)
	}
	return key
}

var testLogRef = LogRef{Database: "ledger", Log: "events"}

// acmeCtx is a caller in tenant acme.
func acmeCtx() context.Context {
	return tenant.WithTenantID(context.Background(), "acme")
}

// newTestLogService composes a LogService over host on shard 1, gated open.
// A nil signers composes the software default.
func newTestLogService(t *testing.T, host *mockHost, signers vlog.HeadSignerProvider) LogService {
	t.Helper()
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: host, enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: noDatabases(t),
		Signers:   signers,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	return svc
}

// noDatabases is a database registry holding no database: every log names a
// database it has no record of, which the log service lets through, fenced
// to no database holding the name.
func noDatabases(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// decodeLogCommand splits one proposed OpVerifiableLog command.
func decodeLogCommand(t *testing.T, cmd []byte) (byte, string, []byte) {
	t.Helper()
	// A fenced log's command arrives in its drop-fence guard: for a name no
	// database holds, the guard that the name's marker is absent.
	if len(cmd) > 0 && cmd[0] == protocol.OpGuarded {
		compares, inner, err := protocol.DecodeGuarded(cmd[1:])
		if err != nil {
			t.Fatalf("DecodeGuarded: %v", err)
		}
		if len(compares) != 1 || !strings.HasPrefix(string(compares[0].Key), DropFencePrefix) {
			t.Fatalf("guard = %+v, want one drop-fence compare", compares)
		}
		cmd = inner
	}
	if len(cmd) == 0 || cmd[0] != protocol.OpVerifiableLog {
		t.Fatalf("proposed command is not OpVerifiableLog: %x", cmd)
	}
	subtype, tenantID, body, err := protocol.DecodeVerifiableLogCommand(cmd[1:])
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCommand: %v", err)
	}
	return subtype, tenantID, body
}

// readHost answers every SyncRead with the function's answer.
func readHost(answer func(query interface{}) (interface{}, error)) *mockHost {
	return &mockHost{syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		return answer(query)
	}}
}

func TestNewLogService_Composes(t *testing.T) {
	svc, err := NewLogService(LogServiceConfig{Resolver: &fixedShardResolver{}, Databases: noDatabases(t), Signers: &staticSignerProvider{}})
	if err != nil || svc == nil {
		t.Fatalf("NewLogService = %v, %v; want a service", svc, err)
	}
}

func TestNewLogService_RequiresTheResolver(t *testing.T) {
	_, err := NewLogService(LogServiceConfig{Databases: noDatabases(t), Signers: &staticSignerProvider{}})
	var notConfigured *SubsystemNotConfiguredError
	if !errors.As(err, &notConfigured) || notConfigured.Subsystem != "vlog shard resolver" {
		t.Errorf("missing resolver: err = %v, want SubsystemNotConfiguredError", err)
	}
}

// TestNewLogService_RequiresTheDatabaseLookup pins that a log service is never
// composed without the registry it checks each database's isolation against.
func TestNewLogService_RequiresTheDatabaseLookup(t *testing.T) {
	_, err := NewLogService(LogServiceConfig{Resolver: &fixedShardResolver{}, Signers: &staticSignerProvider{}})
	var notConfigured *SubsystemNotConfiguredError
	if !errors.As(err, &notConfigured) || notConfigured.Subsystem != "vlog database lookup" {
		t.Errorf("missing database lookup: err = %v, want SubsystemNotConfiguredError", err)
	}
}

// failingLogDatabases is a database registry whose lookup fails.
type failingLogDatabases struct{ err error }

func (f failingLogDatabases) GetOwned(string, string) (*database.Database, error) { return nil, f.err }

var _ LogDatabaseLookup = failingLogDatabases{}

// TestLogService_ServesABarrierDatabase: a barrier-enabled pebble database's
// logs are applied to and read from the database's own barrier store, never
// through the tenant's group, and nothing the log holds reaches the disk in
// plaintext: not an entry, not the log's signing key.
func TestLogService_ServesABarrierDatabase(t *testing.T) {
	dir := t.TempDir()
	mgr := newBarrierDatabaseManager(t, dir)
	svc, cmds := newParentGroupLogService(t, newFenceGroup(t), mgr, nil)
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	const origin = "example.test/secure/events"
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: origin, SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	entries := [][]byte{[]byte("barrier-entry-alpha-0001"), []byte("barrier-entry-bravo-0002"), []byte("barrier-entry-charlie-0003")}
	appended, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: entries})
	if err != nil || appended.FirstIndex != 0 || appended.Count != len(entries) {
		t.Fatalf("Append = %+v, %v; want first index 0, count %d", appended, err, len(entries))
	}
	got, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref})
	if err != nil || len(got.Entries) != len(entries) {
		t.Fatalf("GetEntries = %+v, %v; want %d entries", got, err, len(entries))
	}
	for i, e := range got.Entries {
		if e.Index != uint64(i) || !bytes.Equal(e.Body, entries[i]) {
			t.Errorf("entry %d = %d %q, want %d %q", i, e.Index, e.Body, i, entries[i])
		}
	}
	head, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
	if err != nil || head.Head.Size != uint64(len(entries)) || len(head.Head.Root) == 0 {
		t.Fatalf("Head = %+v, %v; want size %d with a root", head, err, len(entries))
	}
	for i := range entries {
		proof, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: ref, Index: uint64(i), Size: 3})
		if err != nil || proof.Index != uint64(i) || proof.Size != 3 || len(proof.Hashes) == 0 {
			t.Errorf("ProveInclusion(%d, 3) = %+v, %v; want a proof", i, proof, err)
		}
	}
	consistency, err := svc.ProveConsistency(ctx, &ConsistencyRequest{LogRef: ref, Size1: 1, Size2: 3})
	if err != nil || consistency.Size1 != 1 || consistency.Size2 != 3 || len(consistency.Hashes) == 0 {
		t.Errorf("ProveConsistency(1, 3) = %+v, %v; want a proof", consistency, err)
	}
	signed, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: ref})
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	pub, err := created.Key.Public()
	if err != nil {
		t.Fatalf("created key: %v", err)
	}
	if err := vlog.VerifyHead(pub, origin, signed.Head); err != nil || signed.Head.Size != 3 {
		t.Fatalf("VerifyHead(size %d) = %v; want a verified head of size 3", signed.Head.Size, err)
	}
	key, err := (&logKeyReader{route: svc.(*logService).route}).ReadSigningKey(ctx, created.ID, created.Key.Version)
	if err != nil || key == nil || len(key.PKCS8) == 0 {
		t.Fatalf("ReadSigningKey = %v, %v; want the log's key record", key, err)
	}
	assertNoProposedPlaintext(t, *cmds, append([][]byte{key.PKCS8}, entries...))
	assertNoPlaintext(t, dir, append([][]byte{key.PKCS8}, entries...))
}

// newParentGroupBarrierService builds a LogService whose tenant group is g,
// applying each log command through ApplyVerifiableLog, over a manager
// holding acme's barrier-enabled database "secure". cmds records every
// command the service proposes to the group.
func newParentGroupBarrierService(t *testing.T, dir string, g *fenceGroup, signers vlog.HeadSignerProvider) (LogService, *database.Manager, *[][]byte) {
	t.Helper()
	mgr := newBarrierDatabaseManager(t, dir)
	svc, cmds := newParentGroupLogService(t, g, mgr, signers)
	return svc, mgr, cmds
}

// newParentGroupLogService builds a LogService over mgr whose tenant group
// is g, as newParentGroupBarrierService does.
func newParentGroupLogService(t *testing.T, g *fenceGroup, mgr *database.Manager, signers vlog.HeadSignerProvider) (LogService, *[][]byte) {
	t.Helper()
	inner := g.host(t)
	apply := inner.syncProposeFn
	cmds := new([][]byte)
	var mu sync.Mutex
	inner.syncProposeFn = func(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
		mu.Lock()
		*cmds = append(*cmds, append([]byte(nil), cmd...))
		mu.Unlock()
		return apply(ctx, shardID, cmd)
	}
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   signers,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	mgr.SetLogReclaimer(svc.(*logService))
	return svc, cmds
}

// assertNoProposedPlaintext fails t if any command in cmds carries one of
// secrets.
func assertNoProposedPlaintext(t *testing.T, cmds [][]byte, secrets [][]byte) {
	t.Helper()
	for i, cmd := range cmds {
		for _, secret := range secrets {
			if bytes.Contains(cmd, secret) {
				t.Fatalf("proposed command %d carries plaintext %q", i, secret)
			}
		}
	}
}

// TestLogService_BarrierDatabaseLogsLiveInTheParentGroup pins owner ruling
// 1234 option A: a barrier-enabled database's logs are proposed to and read
// from the tenant's Raft group, every proposed payload carries the entries
// and the signing key's PKCS8 only sealed under the database's barrier, and
// the plaintext read back proves its inclusion against the group's root.
func TestLogService_BarrierDatabaseLogsLiveInTheParentGroup(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	svc, _, cmds := newParentGroupBarrierService(t, dir, g, nil)
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	entries := [][]byte{[]byte("parent-entry-alpha-0001"), []byte("parent-entry-bravo-0002"), []byte("parent-entry-charlie-0003")}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: entries}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if len(*cmds) == 0 {
		t.Fatal("the barrier database's log proposed nothing to its parent group")
	}
	key, err := (&logKeyReader{route: svc.(*logService).route}).ReadSigningKey(ctx, created.ID, created.Key.Version)
	if err != nil || key == nil || len(key.PKCS8) == 0 {
		t.Fatalf("ReadSigningKey = %v, %v; want the log's opened key record", key, err)
	}
	assertNoProposedPlaintext(t, *cmds, append([][]byte{key.PKCS8}, entries...))
	got, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref})
	if err != nil || len(got.Entries) != len(entries) {
		t.Fatalf("GetEntries = %+v, %v; want %d entries", got, err, len(entries))
	}
	for i, e := range got.Entries {
		if !bytes.Equal(e.Body, entries[i]) {
			t.Errorf("entry %d = %q, want %q", i, e.Body, entries[i])
		}
	}
	head, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
	if err != nil || head.Head.Size != uint64(len(entries)) {
		t.Fatalf("Head = %+v, %v; want size %d", head, err, len(entries))
	}
	for i, e := range entries {
		p, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: ref, Index: uint64(i), Size: head.Head.Size})
		if err != nil {
			t.Fatalf("ProveInclusion(%d): %v", i, err)
		}
		if err := proof.VerifyInclusion(rfc6962.DefaultHasher, uint64(i), head.Head.Size, rfc6962.DefaultHasher.HashLeaf(e), p.Hashes, head.Head.Root); err != nil {
			t.Fatalf("VerifyInclusion(%d) of the plaintext: %v", i, err)
		}
	}
}

// newCreateOverLogsService wires a DatabaseService and a parent-group
// LogService over one barrier-capable manager whose incarnations are marked
// in the group's store, with the log service as the database service's
// reclaimer when wired is true.
func newCreateOverLogsService(t *testing.T, wired bool, opts ...DatabaseServiceOption) (LogService, *DatabaseService) {
	t.Helper()
	g := newFenceGroup(t)
	mgr := newBarrierDatabaseManager(t, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	svc, _ := newParentGroupLogService(t, g, mgr, nil)
	dbs := NewDatabaseService(mgr, opts...).(*DatabaseService)
	if wired {
		dbs.SetLogReclaimer(svc.(*logService))
	} else {
		dbs.SetLogReclaimer(nil)
	}
	return svc, dbs
}

// createLegacyLog creates ref's log while its database name has no catalog
// record, so the log lands in the tenant group as plaintext with no
// incarnation, and appends two entries to it.
func createLegacyLog(t *testing.T, svc LogService, ctx context.Context, ref LogRef) [][]byte {
	t.Helper()
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/legacy/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog under the uncatalogued name: %v", err)
	}
	entries := [][]byte{[]byte("legacy-entry-alpha-0001"), []byte("legacy-entry-bravo-0002")}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: entries}); err != nil {
		t.Fatalf("Append under the uncatalogued name: %v", err)
	}
	return entries
}

// assertLogReads checks that ref's log still reads entries.
func assertLogReads(t *testing.T, svc LogService, ctx context.Context, ref LogRef, entries [][]byte) {
	t.Helper()
	got, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref})
	if err != nil || len(got.Entries) != len(entries) {
		t.Fatalf("GetEntries = %+v, %v; want %d entries", got, err, len(entries))
	}
	for i, e := range got.Entries {
		if !bytes.Equal(e.Body, entries[i]) {
			t.Fatalf("entry %d = %q, want %q", i, e.Body, entries[i])
		}
	}
}

func legacyBarrierConfig(name, dataDir string) database.DatabaseConfig {
	return database.DatabaseConfig{
		Name: name, Backend: database.BackendPebble, DataDir: dataDir,
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
	}
}

func TestLogService_BarrierDatabaseCreateOverExistingLogsIsRefused(t *testing.T) {
	svc, dbs := newCreateOverLogsService(t, true)
	ctx := context.Background()
	ref := LogRef{Database: "legacy", Log: "events"}
	entries := createLegacyLog(t, svc, ctx, ref)
	_, err := dbs.CreateWithCredentials(ctx, legacyBarrierConfig("legacy", filepath.Join(t.TempDir(), "legacy")), seal.MustCredentials(ctx, []byte(barrierDatabasePass)))
	exists, ok := errors.AsType[*DatabaseLogsExistError](err)
	if !ok || exists.Logs != 1 || exists.Database != "legacy" {
		t.Fatalf("barrier create over a name holding a log = %v; want DatabaseLogsExistError for 1 log", err)
	}
	if _, err := dbs.Get("legacy"); err == nil {
		t.Fatal("a refused barrier create left a catalog record")
	}
	assertLogReads(t, svc, ctx, ref, entries)
}

func TestLogService_BarrierDatabaseCreateForTenantOverExistingLogsIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []DatabaseServiceOption
	}{
		{name: "prefix tenant"},
		{name: "barrier tenant", opts: []DatabaseServiceOption{WithTenantInfoLookup(&fakeTenantInfoLookup{info: &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationBarrier}})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, dbs := newCreateOverLogsService(t, true, tc.opts...)
			counting := &countingLogReclaimer{LogReclaimer: svc.(*logService)}
			dbs.SetLogReclaimer(counting)
			ctx := acmeCtx()
			ref := LogRef{Database: "legacy", Log: "events"}
			entries := createLegacyLog(t, svc, ctx, ref)
			_, err := dbs.CreateForTenantWithCredentials(ctx, legacyBarrierConfig("legacy", ""), seal.MustCredentials(ctx, []byte(barrierDatabasePass)))
			if !errors.As(err, new(*database.SharedStoreBarrierUnsupportedError)) {
				t.Fatalf("tenant barrier create over a name holding a log = %v; want SharedStoreBarrierUnsupportedError", err)
			}
			if _, ok := errors.AsType[*DatabaseLogsExistError](err); ok {
				t.Fatalf("tenant barrier create answered DatabaseLogsExistError: %v", err)
			}
			if _, err := dbs.manager.GetOwned("legacy", "acme"); err == nil {
				t.Fatal("a refused tenant barrier create left a catalog record")
			}
			if n := counting.creates.Load(); n != 0 {
				t.Fatalf("tenant barrier create ran %d log checks; want none", n)
			}
			assertLogReads(t, svc, ctx, ref, entries)
		})
	}
}

// countingLogReclaimer counts the create-time log checks it passes through.
type countingLogReclaimer struct {
	LogReclaimer
	creates atomic.Int64
}

func (c *countingLogReclaimer) CheckCreateDatabaseLogs(ctx context.Context, tenantID, name string) error {
	c.creates.Add(1)
	return c.LogReclaimer.CheckCreateDatabaseLogs(ctx, tenantID, name)
}

func TestLogService_PlainDatabaseCreateOverExistingLogsAdoptsThem(t *testing.T) {
	svc, dbs := newCreateOverLogsService(t, true)
	ctx := context.Background()
	ref := LogRef{Database: "legacy", Log: "events"}
	entries := createLegacyLog(t, svc, ctx, ref)
	cfg := legacyBarrierConfig("legacy", filepath.Join(t.TempDir(), "legacy"))
	cfg.Barrier = nil
	if _, err := dbs.CreateWithCredentials(ctx, cfg, seal.Credentials{}); err != nil {
		t.Fatalf("plain create over a name holding a log: %v", err)
	}
	assertLogReads(t, svc, ctx, ref, entries)
}

func TestLogService_BarrierDatabaseCreateWithNoLogsSucceeds(t *testing.T) {
	_, dbs := newCreateOverLogsService(t, true)
	ctx := context.Background()
	if _, err := dbs.CreateWithCredentials(ctx, legacyBarrierConfig("fresh", filepath.Join(t.TempDir(), "fresh")), seal.MustCredentials(ctx, []byte(barrierDatabasePass))); err != nil {
		t.Fatalf("barrier create over a name with no logs: %v", err)
	}
}

func TestLogService_BarrierDatabaseHidesAPlaintextLogCreatedBeforeIt(t *testing.T) {
	// With the reclaimer unwired neither create-time check runs.
	svc, dbs := newCreateOverLogsService(t, false)
	ctx := context.Background()
	ref := LogRef{Database: "legacy", Log: "events"}
	createLegacyLog(t, svc, ctx, ref)
	if _, err := dbs.CreateWithCredentials(ctx, legacyBarrierConfig("legacy", filepath.Join(t.TempDir(), "legacy")), seal.MustCredentials(ctx, []byte(barrierDatabasePass))); err != nil {
		t.Fatalf("barrier create with the check bypassed: %v", err)
	}
	if got, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref}); !errors.As(err, new(*vlog.LogNotFoundError)) {
		t.Fatalf("GetEntries of the plaintext log = %+v, %v; want LogNotFoundError", got, err)
	}
	if got, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("sealed-entry-0003")}}); !errors.As(err, new(*vlog.LogNotFoundError)) {
		t.Fatalf("Append to the plaintext log = %+v, %v; want LogNotFoundError", got, err)
	}
	listed, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "legacy"})
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	for _, l := range listed.Logs {
		if l.Log == ref.Log {
			t.Fatalf("ListLogs = %+v; want the plaintext log left out", listed.Logs)
		}
	}
}

// racingLogReclaimer runs race once, after the first create-time log check
// passes and before the database is created.
type racingLogReclaimer struct {
	LogReclaimer
	race func()
}

func (r *racingLogReclaimer) CheckCreateDatabaseLogs(ctx context.Context, tenantID, name string) error {
	err := r.LogReclaimer.CheckCreateDatabaseLogs(ctx, tenantID, name)
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	return err
}

func TestLogService_BarrierDatabaseCreateRacingCreateLogLeavesNoHiddenLog(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		create func(dbs *DatabaseService, ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) error
		held   func(dbs *DatabaseService) bool
	}{
		{
			name: "system tenant",
			ctx:  context.Background(),
			create: func(dbs *DatabaseService, ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) error {
				_, err := dbs.CreateWithCredentials(ctx, cfg, creds)
				return err
			},
			held: func(dbs *DatabaseService) bool { _, err := dbs.Get("legacy"); return err == nil },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, dbs := newCreateOverLogsService(t, true)
			ref := LogRef{Database: "legacy", Log: "events"}
			var entries [][]byte
			dbs.logReclaimer = &racingLogReclaimer{LogReclaimer: dbs.logReclaimer, race: func() {
				entries = createLegacyLog(t, svc, tc.ctx, ref)
			}}
			err := tc.create(dbs, tc.ctx, legacyBarrierConfig("legacy", filepath.Join(t.TempDir(), "legacy")), seal.MustCredentials(tc.ctx, []byte(barrierDatabasePass)))
			if entries == nil {
				t.Fatal("the racing CreateLog did not run")
			}
			if exists, ok := errors.AsType[*DatabaseLogsExistError](err); !ok || exists.Logs != 1 || exists.Database != "legacy" {
				t.Fatalf("barrier create racing a CreateLog = %v; want DatabaseLogsExistError for 1 log", err)
			}
			if tc.held(dbs) {
				t.Fatal("a refused barrier create left a catalog record")
			}
			assertLogReads(t, svc, tc.ctx, ref, entries)
		})
	}
}

// TestLogService_BarrierDatabaseReadOfAMissingKeyIsNil pins the barrier
// database store's read of a key version that does not exist: the read
// answers no key and the parent group's KeyNotFoundError, never a type
// mismatch, whichever nil the store's key case passes through.
func TestLogService_BarrierDatabaseReadOfAMissingKeyIsNil(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	svc, _, _ := newParentGroupBarrierService(t, dir, g, nil)
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	key, err := (&logKeyReader{route: svc.(*logService).route}).ReadSigningKey(ctx, created.ID, created.Key.Version+41)
	var notFound *vlog.KeyNotFoundError
	if key != nil || !errors.As(err, &notFound) {
		t.Fatalf("ReadSigningKey(missing version) = %v, %v; want no key and a KeyNotFoundError", key, err)
	}
}

// TestLogService_SealedBarrierDatabaseRefusesWhileItsGroupApplies pins that
// a sealed barrier database's log calls are refused with BarrierSealedError
// and propose nothing, while the parent group goes on serving the logs of
// the tenant's other databases.
func TestLogService_SealedBarrierDatabaseRefusesWhileItsGroupApplies(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	svc, mgr, cmds := newParentGroupBarrierService(t, dir, g, nil)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "plain", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create acme/plain: %v", err)
	}
	ctx := acmeCtx()
	secure, plain := LogRef{Database: "secure", Log: "events"}, LogRef{Database: "plain", Log: "events"}
	for _, ref := range []LogRef{secure, plain} {
		if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/" + ref.Database, SigningKeyType: vlog.SignatureEd25519}); err != nil {
			t.Fatalf("CreateLog %s: %v", ref.Database, err)
		}
	}
	if err := mgr.BarrierManager().SealDatabase("secure", "acme"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	proposed := len(*cmds)
	for call, run := range barrierDatabaseCalls(ctx, svc) {
		var sealed *BarrierSealedError
		if err := run(); !errors.As(err, &sealed) || sealed.TenantID != "acme" || sealed.Database != "secure" {
			t.Errorf("sealed %s: err = %v, want *BarrierSealedError for acme/secure", call, err)
		}
	}
	if len(*cmds) != proposed {
		t.Fatalf("the sealed database proposed %d commands", len(*cmds)-proposed)
	}
	appended, err := svc.Append(ctx, &AppendRequest{LogRef: plain, Entries: [][]byte{[]byte("plain-0")}})
	if err != nil || appended.FirstIndex != 0 {
		t.Fatalf("Append to acme/plain while acme/secure is sealed = %+v, %v; want first index 0", appended, err)
	}
}

// TestLogService_BarrierDatabaseAppendNeedsTheSealedFeature pins that a
// barrier database's writes, which carry the sealed sub-types, are refused
// with LogFeatureNotActiveError naming featuregate.VerifiableLogSealed, and
// propose nothing, until every replica of the parent group carries it.
func TestLogService_BarrierDatabaseAppendNeedsTheSealedFeature(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	upgraded, mgr, cmds := newParentGroupBarrierService(t, dir, g, nil)
	active := map[feature.Feature]bool{}
	for _, f := range featuregate.Supported() {
		active[f] = f != featuregate.VerifiableLogSealed
	}
	mixed, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &featureHost{mockHost: g.host(t), active: active}, shardID: 1},
		Databases: mgr,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	wantRefused := func(op string, err error) {
		t.Helper()
		var inactive *LogFeatureNotActiveError
		if !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogSealed || inactive.TenantID != "acme" || inactive.ShardID != 1 {
			t.Fatalf("%s on a mixed group = %v, want *LogFeatureNotActiveError for %s on shard 1", op, err, featuregate.VerifiableLogSealed)
		}
	}
	_, err = mixed.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	wantRefused("CreateLog", err)
	if _, err := upgraded.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog on an upgraded group: %v", err)
	}
	proposed := len(*cmds)
	_, err = mixed.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("mixed-0")}})
	wantRefused("Append", err)
	if len(*cmds) != proposed {
		t.Fatalf("the refused append proposed %d commands", len(*cmds)-proposed)
	}
	if appended, err := upgraded.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("upgraded-0")}}); err != nil || appended.FirstIndex != 0 {
		t.Fatalf("Append on an upgraded group = %+v, %v; want first index 0", appended, err)
	}
}

func TestLogService_BarrierDatabaseCreateLogNeedsTheLogDropFeature(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	mgr := newBarrierDatabaseManager(t, dir, database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	upgraded, cmds := newParentGroupLogService(t, g, mgr, nil)
	active := map[feature.Feature]bool{}
	for _, f := range featuregate.Supported() {
		active[f] = f != featuregate.VerifiableLogDrop
	}
	mixed, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &featureHost{mockHost: g.host(t), active: active}, shardID: 1},
		Databases: mgr,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := acmeCtx()
	req := &CreateLogRequest{LogRef: LogRef{Database: "secure", Log: "events"}, Origin: "example.test/secure/events"}
	proposed := len(*cmds)
	_, err = mixed.CreateLog(ctx, req)
	var inactive *LogFeatureNotActiveError
	if !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogDrop || inactive.TenantID != "acme" || inactive.ShardID != 1 {
		t.Fatalf("CreateLog on a mixed group = %v, want *LogFeatureNotActiveError for %s on shard 1", err, featuregate.VerifiableLogDrop)
	}
	if len(*cmds) != proposed {
		t.Fatalf("the refused create proposed %d commands", len(*cmds)-proposed)
	}
	if _, err := upgraded.CreateLog(ctx, req); err != nil {
		t.Fatalf("CreateLog on an upgraded group: %v", err)
	}
	if len(*cmds) != proposed+1 {
		t.Fatalf("CreateLog on an upgraded group proposed %d commands, want 1", len(*cmds)-proposed)
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[proposed])
	if _, desc, _, err := protocol.DecodeVerifiableLogCreate(tenantID, body); err != nil || desc.Incarnation == "" {
		t.Fatalf("decoded create = %+v, %v; want the database's incarnation", desc, err)
	}
}

// TestLogService_BarrierDatabaseKeyWritesMintNoKeyWithoutTheSealedFeature
// proves a barrier database's create and key rotation are refused for the
// sealed feature before the signer provider mints a key: a provider key no
// descriptor names would outlive the refusal (the provider has no delete).
func TestLogService_BarrierDatabaseKeyWritesMintNoKeyWithoutTheSealedFeature(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	upgraded, mgr, cmds := newParentGroupBarrierService(t, dir, g, nil)
	active := map[feature.Feature]bool{}
	for _, f := range featuregate.Supported() {
		active[f] = f != featuregate.VerifiableLogSealed
	}
	keys := &countingKeyProvider{staticSignerProvider: staticSignerProvider{created: vlog.CreatedKey{Ref: "hsm:1", Public: newHSMProviderKey(t)}}}
	mixed, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &featureHost{mockHost: g.host(t), active: active}, shardID: 1},
		Databases: mgr,
		Signers:   keys,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	wantRefused := func(op string, err error) {
		t.Helper()
		var inactive *LogFeatureNotActiveError
		if !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogSealed || inactive.TenantID != "acme" || inactive.ShardID != 1 {
			t.Fatalf("%s on a mixed group = %v, want *LogFeatureNotActiveError for %s on shard 1", op, err, featuregate.VerifiableLogSealed)
		}
		if keys.creates != 0 {
			t.Fatalf("the refused %s minted %d provider keys", op, keys.creates)
		}
	}
	proposed := len(*cmds)
	_, err = mixed.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	wantRefused("CreateLog", err)
	if len(*cmds) != proposed {
		t.Fatalf("the refused create proposed %d commands", len(*cmds)-proposed)
	}
	if _, err := upgraded.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog on an upgraded group: %v", err)
	}
	proposed = len(*cmds)
	_, err = mixed.RotateKey(ctx, &RotateKeyRequest{LogRef: ref, SigningKeyType: vlog.SignatureEd25519})
	wantRefused("RotateKey", err)
	if len(*cmds) != proposed {
		t.Fatalf("the refused rotation proposed %d commands", len(*cmds)-proposed)
	}
}

// TestLogService_BarrierDatabaseDropReclaimsItsLogsInTheParentGroup pins
// that dropping a barrier database reclaims its logs from the parent group:
// the descriptor is gone from the group's store and a database re-created
// under the name holds no log.
func TestLogService_BarrierDatabaseDropReclaimsItsLogsInTheParentGroup(t *testing.T) {
	dir := t.TempDir()
	g := newFenceGroup(t)
	svc, mgr, _ := newParentGroupBarrierService(t, dir, g, nil)
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("dropped-entry-0001")}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := mgr.DropForTenant(ctx, "secure"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	var notFound *vlog.LogNotFoundError
	g.mu.Lock()
	_, err = vlog.ReadDescriptor(g.store, created.ID)
	g.mu.Unlock()
	if !errors.As(err, &notFound) {
		t.Fatalf("descriptor after the drop = %v, want *vlog.LogNotFoundError", err)
	}
	createBarrierDatabase(t, mgr, "acme", filepath.Join(dir, "acme-again"))
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: ref}); !errors.As(err, &notFound) {
		t.Fatalf("Head of the re-created database = %v, want *vlog.LogNotFoundError", err)
	}
}

// assertNoPlaintext fails t when any file under dir holds any of secrets.
func assertNoPlaintext(t *testing.T, dir string, secrets [][]byte) {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open root %s: %v", dir, err)
	}
	files := 0
	err = fs.WalkDir(root.FS(), ".", func(path string, e fs.DirEntry, err error) error {
		if err != nil || !e.Type().IsRegular() {
			return err
		}
		files++
		data, err := root.ReadFile(path)
		if err != nil {
			return err
		}
		for _, secret := range secrets {
			if bytes.Contains(data, secret) {
				t.Errorf("%s holds %q in plaintext", filepath.Join(dir, path), secret)
			}
		}
		return nil
	})
	if cerr := root.Close(); cerr != nil {
		t.Fatalf("close root %s: %v", dir, cerr)
	}
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if files == 0 {
		t.Fatalf("%s holds no files; the database wrote nowhere the walk reads", dir)
	}
}

// barrierDatabasePass is the passphrase newBarrierDatabaseManager seals each
// barrier database with.
const barrierDatabasePass = "db-pass"

// newBarrierDatabaseManager returns a pebble database manager with a database
// barrier manager over an initialised system barrier, holding acme's unsealed
// passphrase barrier database "secure", every file it writes under dir.
func newBarrierDatabaseManager(t *testing.T, dir string, opts ...database.ManagerOption) *database.Manager {
	t.Helper()
	system, _ := newTestSoftwareBarrier(t)
	ctx := context.Background()
	if err := system.Initialize(ctx, seal.MustCredentials(ctx, []byte("system-pass"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	bm, err := database.NewDatabaseBarrierManager(testLogger(), system)
	if err != nil {
		t.Fatalf("NewDatabaseBarrierManager: %v", err)
	}
	mgr := databasetest.NewManager(nil, filepath.Join(dir, "manager"), append([]database.ManagerOption{database.WithBarrierManager(bm)}, opts...)...)
	t.Cleanup(func() { _ = mgr.Close() })
	createBarrierDatabase(t, mgr, "acme", filepath.Join(dir, "acme"))
	return mgr
}

// createBarrierDatabase creates tenantID's unsealed pebble passphrase barrier
// database "secure", its dedicated store in dataDir.
func createBarrierDatabase(t *testing.T, mgr *database.Manager, tenantID, dataDir string) *database.Database {
	t.Helper()
	ctx := context.Background()
	db, err := mgr.CreateWithCredentials(ctx, database.DatabaseConfig{
		TenantID: tenantID, Name: "secure", Backend: database.BackendPebble,
		DataDir: dataDir,
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
	}, seal.MustCredentials(ctx, []byte(barrierDatabasePass)))
	if err != nil {
		t.Fatalf("create %s's pebble barrier database: %v", tenantID, err)
	}
	if !db.BarrierEnabled() || db.Status() == database.StatusSealed {
		t.Fatalf("pebble barrier database: barrier enabled %v, status %v; want an unsealed barrier database", db.BarrierEnabled(), db.Status())
	}
	return db
}

// newBarrierLogService serves databases through a recording tenant host and
// returns the commands it proposed and the reads it answered.
func newBarrierLogService(t *testing.T, databases LogDatabaseLookup, signers vlog.HeadSignerProvider) (LogService, *[][]byte, *int) {
	t.Helper()
	host, cmds := recordingHost(sm.Result{})
	reads := new(int)
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		*reads++
		return nil, errors.New("unexpected read")
	}
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: host, enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: databases,
		Signers:   signers,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	return svc, cmds, reads
}

func TestLogService_BarrierDatabaseLifecycle(t *testing.T) {
	dir := t.TempDir()
	mgr := newBarrierDatabaseManager(t, dir)
	createBarrierDatabase(t, mgr, "globex", filepath.Join(dir, "globex"))
	g := newFenceGroup(t)
	svc, cmds := newParentGroupLogService(t, g, mgr, nil)
	acme, globex := acmeCtx(), tenant.WithTenantID(context.Background(), "globex")
	ref := LogRef{Database: "secure", Log: "events"}
	for name, ctx := range map[string]context.Context{"acme": acme, "globex": globex} {
		if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: name + "/secure/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
			t.Fatalf("%s CreateLog: %v", name, err)
		}
	}
	if _, err := svc.Append(acme, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("a0"), []byte("a1"), []byte("a2")}}); err != nil {
		t.Fatalf("acme Append: %v", err)
	}
	if _, err := svc.Append(globex, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("g0")}}); err != nil {
		t.Fatalf("globex Append: %v", err)
	}
	headOf := func(svc LogService, ctx context.Context) vlog.Head {
		t.Helper()
		h, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
		if err != nil {
			t.Fatalf("Head: %v", err)
		}
		return h.Head
	}
	before := headOf(svc, acme)
	if before.Size != 3 || headOf(svc, globex).Size != 1 {
		t.Fatalf("heads acme %d, globex %d; want 3 and 1", before.Size, headOf(svc, globex).Size)
	}

	if err := mgr.BarrierManager().SealDatabase("secure", "acme"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	for call, run := range barrierDatabaseCalls(acme, svc) {
		var sealed *BarrierSealedError
		if err := run(); !errors.As(err, &sealed) || sealed.TenantID != "acme" || sealed.Database != "secure" {
			t.Errorf("sealed %s: err = %v, want *BarrierSealedError for acme/secure", call, err)
		}
	}
	if headOf(svc, globex).Size != 1 {
		t.Fatalf("sealing acme's database changed globex's log")
	}

	if err := mgr.BarrierManager().UnsealDatabase(context.Background(), "secure", "acme", seal.MustCredentials(context.Background(), []byte(barrierDatabasePass))); err != nil {
		t.Fatalf("UnsealDatabase: %v", err)
	}
	if after := headOf(svc, acme); after.Size != before.Size || !bytes.Equal(after.Root, before.Root) {
		t.Fatalf("unsealed head = %d %x, want %d %x", after.Size, after.Root, before.Size, before.Root)
	}
	appended, err := svc.Append(acme, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("a3")}})
	if err != nil || appended.FirstIndex != 3 {
		t.Fatalf("Append after unseal = %+v, %v; want first index 3", appended, err)
	}
	fresh, _ := newParentGroupLogService(t, g, mgr, nil)
	mgr.SetLogReclaimer(svc.(*logService))
	if got, want := headOf(fresh, acme), headOf(svc, acme); got.Size != 4 || !bytes.Equal(got.Root, want.Root) {
		t.Fatalf("a fresh service's head = %d %x, want 4 %x", got.Size, got.Root, want.Root)
	}

	if err := mgr.DropForTenant(acme, "secure"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	createBarrierDatabase(t, mgr, "acme", filepath.Join(dir, "acme-again"))
	var notFound *vlog.LogNotFoundError
	if _, err := svc.Head(acme, &HeadRequest{LogRef: ref}); !errors.As(err, &notFound) {
		t.Fatalf("Head of the re-created database = %v, want *vlog.LogNotFoundError", err)
	}
	if headOf(svc, globex).Size != 1 {
		t.Fatalf("dropping acme's database changed globex's log")
	}
	if len(*cmds) == 0 {
		t.Fatal("the barrier databases' logs proposed nothing to their parent group")
	}
}

// A seal and unseal with no log call in between leaves the log served: the
// cached chain of the stopped incarnation is dropped, not taken for a seal.
func TestLogService_BarrierDatabaseSealUnsealWithoutALogCallServes(t *testing.T) {
	dir := t.TempDir()
	mgr := newBarrierDatabaseManager(t, dir)
	svc, _ := newParentGroupLogService(t, newFenceGroup(t), mgr, nil)
	acme := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	if _, err := svc.CreateLog(acme, &CreateLogRequest{LogRef: ref, Origin: "acme/secure/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if _, err := svc.Append(acme, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("a0"), []byte("a1")}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := mgr.BarrierManager().SealDatabase("secure", "acme"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	if err := mgr.BarrierManager().UnsealDatabase(context.Background(), "secure", "acme", seal.MustCredentials(context.Background(), []byte(barrierDatabasePass))); err != nil {
		t.Fatalf("UnsealDatabase: %v", err)
	}
	h, err := svc.Head(acme, &HeadRequest{LogRef: ref})
	if err != nil || h.Head.Size != 2 {
		t.Fatalf("Head after seal and unseal = %+v, %v; want size 2", h, err)
	}
	appended, err := svc.Append(acme, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("a2")}})
	if err != nil || appended.FirstIndex != 2 {
		t.Fatalf("Append after seal and unseal = %+v, %v; want first index 2", appended, err)
	}
}

// A sealed barrier database refuses a create or a rotation before the
// signer provider is asked for a key.
func TestLogService_SealedBarrierDatabaseMintsNoKey(t *testing.T) {
	dir := t.TempDir()
	mgr := newBarrierDatabaseManager(t, dir)
	hsm := newHSMProvider()
	svc, _, _ := newBarrierLogService(t, mgr, hsm)
	acme := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	if _, err := svc.CreateLog(acme, &CreateLogRequest{LogRef: ref, Origin: "acme/secure/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if err := mgr.BarrierManager().SealDatabase("secure", "acme"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	minted := len(hsm.created)
	var sealed *BarrierSealedError
	other := LogRef{Database: "secure", Log: "other"}
	if _, err := svc.CreateLog(acme, &CreateLogRequest{LogRef: other, Origin: "acme/secure/other", SigningKeyType: vlog.SignatureEd25519}); !errors.As(err, &sealed) {
		t.Fatalf("CreateLog on a sealed database = %v, want *BarrierSealedError", err)
	}
	if _, err := svc.RotateKey(acme, &RotateKeyRequest{LogRef: ref, SigningKeyType: vlog.SignatureEd25519}); !errors.As(err, &sealed) {
		t.Fatalf("RotateKey on a sealed database = %v, want *BarrierSealedError", err)
	}
	if len(hsm.created) != minted {
		t.Fatalf("the provider minted %d keys for refused requests", len(hsm.created)-minted)
	}
}

func TestLogService_RefusesALegacyRaftBarrierRecord(t *testing.T) {
	legacy := database.NewDatabase(database.DatabaseConfig{
		TenantID: "acme", Name: "secure", Backend: database.BackendRaft,
		Raft:    &database.DatabaseRaftConfig{ShardID: 7},
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
	}, nil, t.TempDir())
	legacy.SetBarrierEnabled(true)
	hsm := newHSMProvider()
	svc, cmds, reads := newBarrierLogService(t, &oneDatabase{db: legacy}, hsm)
	for call, run := range barrierDatabaseCalls(acmeCtx(), svc) {
		var refused *database.BarrierOffDataPathError
		if err := run(); !errors.As(err, &refused) {
			t.Errorf("%s: err = %v, want *database.BarrierOffDataPathError", call, err)
		}
	}
	if len(*cmds) != 0 || *reads != 0 || len(hsm.created) != 0 {
		t.Fatalf("a refused log operation proposed %d commands, read %d times and minted %d keys", len(*cmds), *reads, len(hsm.created))
	}
}

// oneDatabase is a LogDatabaseLookup holding one database record.
type oneDatabase struct{ db *database.Database }

func (o *oneDatabase) GetOwned(name, tenantID string) (*database.Database, error) {
	if name != o.db.Name() || tenantID != o.db.TenantID() {
		return nil, &database.NotFoundError{Name: name}
	}
	return o.db, nil
}

// barrierDatabaseCalls is every LogService call on acme's barrier database
// secure.
func barrierDatabaseCalls(ctx context.Context, svc LogService) map[string]func() error {
	ref := LogRef{Database: "secure", Log: "events"}
	return map[string]func() error{
		"create": func() error {
			_, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "o", SigningKeyType: vlog.SignatureEd25519})
			return err
		},
		"rotate key": func() error {
			_, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: ref, SigningKeyType: vlog.SignatureEd25519})
			return err
		},
		"append": func() error {
			_, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("e")}})
			return err
		},
		"sign head": func() error {
			_, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: ref})
			return err
		},
		"expire bodies": func() error {
			_, err := svc.ExpireBodies(ctx, &ExpireBodiesRequest{LogRef: ref, Cutoff: 1})
			return err
		},
		"get entries": func() error {
			_, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref})
			return err
		},
		"head": func() error {
			_, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
			return err
		},
		"prove inclusion": func() error {
			_, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: ref, Index: 0, Size: 1})
			return err
		},
		"prove consistency": func() error {
			_, err := svc.ProveConsistency(ctx, &ConsistencyRequest{LogRef: ref, Size1: 1, Size2: 2})
			return err
		},
		"list": func() error {
			_, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "secure"})
			return err
		},
	}
}

// TestLogService_DatabaseLookupFailureRefuses pins that a registry that cannot
// answer refuses the operation rather than letting it through unchecked.
func TestLogService_DatabaseLookupFailureRefuses(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	dropping := &database.DroppingError{Name: "ledger"}
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: host, enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: failingLogDatabases{err: dropping},
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	if _, err := svc.Append(acmeCtx(), &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("e")}}); !errors.Is(err, dropping) {
		t.Errorf("Append: err = %v, want the lookup's error", err)
	}
	if _, err := svc.ListLogs(acmeCtx(), &ListLogsRequest{Database: "ledger"}); !errors.Is(err, dropping) {
		t.Errorf("ListLogs: err = %v, want the lookup's error", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a refused append proposed %d commands", len(*cmds))
	}
}

// TestNewLogService_DefaultsToTheSoftwareProvider pins that a composer which
// passes no provider gets the software one: the created key is the log's own
// sealed record, proposed with the descriptor.
func TestNewLogService_DefaultsToTheSoftwareProvider(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc, err := NewLogService(LogServiceConfig{Resolver: &fixedShardResolver{host: &gatedHost{mockHost: host, enabled: map[uint64]bool{1: true}}, shardID: 1}, Databases: noDatabases(t)})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	if _, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureECDSAP256SHA256}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	if _, _, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body); err != nil || key == nil {
		t.Fatalf("decoded create key = %v, %v; want the software record", key, err)
	}
}

func TestLogService_CreateLog_ProposesTheDescriptor(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc := newTestLogService(t, host, nil)
	resp, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "db.example.com/events"})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	want := vlog.LogID{TenantID: "acme", Database: "ledger", Log: "events"}
	if resp.ID != want || resp.Key != nil {
		t.Fatalf("CreateLog = %+v, want %+v with no key", resp, want)
	}
	subtype, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	if subtype != protocol.VerifiableLogSubtypeCreate {
		t.Fatalf("subtype = %d, want create", subtype)
	}
	id, desc, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body)
	if err != nil || id != want || desc.Origin != "db.example.com/events" || desc.Hash != vlog.HashSHA256 || key != nil || len(desc.Keys) != 0 {
		t.Fatalf("decoded create = %+v, %+v, key %v, %v", id, desc, key, err)
	}
}

func TestLogService_CreateLog_GeneratesTheLogsOwnKey(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc := newTestLogService(t, host, nil)
	resp, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if resp.Key == nil || resp.Key.Ref != vlog.KeyRef(vlog.FirstKeyVersion) || resp.Key.Version != vlog.FirstKeyVersion {
		t.Fatalf("Key = %+v, want the first key version's", resp.Key)
	}
	if len(*cmds) != 1 {
		t.Fatalf("CreateLog proposed %d commands, want the one carrying descriptor and key", len(*cmds))
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	_, desc, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body)
	if err != nil || key == nil || key.Version != vlog.FirstKeyVersion || len(desc.Keys) != 1 || desc.Keys[0].Ref != resp.Key.Ref {
		t.Fatalf("decoded create = %+v, key %v, %v; want the generated key", desc, key, err)
	}
}

// TestLogService_CreateLog_HardwareProviderWritesNoRecord pins the seam: an
// injected provider creates the key, the descriptor records its reference
// and public key, and the proposal carries no key record.
func TestLogService_CreateLog_HardwareProviderWritesNoRecord(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	hsm := newHSMProvider()
	svc := newTestLogService(t, host, hsm)
	resp, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if len(hsm.created) != 1 || hsm.created[0].Version != vlog.FirstKeyVersion || hsm.created[0].TenantID != "acme" {
		t.Fatalf("provider asked to create %+v", hsm.created)
	}
	if resp.Key == nil || resp.Key.Ref != "hsm:1" {
		t.Fatalf("Key = %+v, want the provider's reference", resp.Key)
	}
	subtype, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	_, desc, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body)
	if subtype != protocol.VerifiableLogSubtypeCreate || err != nil || key != nil || len(desc.Keys) != 1 || desc.Keys[0].Ref != "hsm:1" {
		t.Fatalf("decoded create = %d, %+v, key %v, %v; want the reference and no record", subtype, desc, key, err)
	}
}

func TestLogService_CreateLog_Refusals(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc := newTestLogService(t, host, nil)
	ctx := acmeCtx()

	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant create: err = %v, want CrossTenantDeniedError", err)
	}
	var badName *vlog.InvalidLogNameError
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: LogRef{Database: "d", Log: "a/b"}}); !errors.As(err, &badName) {
		t.Errorf("slash in name: err = %v, want InvalidLogNameError", err)
	}
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, SigningKeyType: "rot13"}); err == nil {
		t.Error("unknown key type: no error")
	}
	if len(*cmds) != 0 {
		t.Fatalf("a refused create proposed %d commands", len(*cmds))
	}
}

// TestLogService_CreateLog_RefusesWhatTheProviderAnswers pins that a
// provider's failure, and a key it answers that cannot be recorded, refuse
// the create before anything is proposed.
func TestLogService_CreateLog_RefusesWhatTheProviderAnswers(t *testing.T) {
	providerErr := errors.New("hsm offline")
	for name, p := range map[string]*staticSignerProvider{
		"provider failure": {createErr: providerErr},
		"no public key":    {created: vlog.CreatedKey{Ref: "hsm:1"}},
		"no reference":     {created: vlog.CreatedKey{Public: newHSMProviderKey(t)}},
	} {
		t.Run(name, func(t *testing.T) {
			host, cmds := recordingHost(sm.Result{})
			svc := newTestLogService(t, host, p)
			if _, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519}); err == nil {
				t.Fatal("CreateLog: no error")
			}
			if len(*cmds) != 0 {
				t.Fatalf("a refused create proposed %d commands", len(*cmds))
			}
		})
	}
}

// newHSMProviderKey answers a fresh Ed25519 public key.
func newHSMProviderKey(t *testing.T) crypto.PublicKey {
	t.Helper()
	k, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	signer, _, err := k.Signer()
	if err != nil {
		t.Fatalf("Signer: %v", err)
	}
	return signer.Public()
}

// rotateHost answers the descriptor read with desc and records proposals.
func rotateHost(desc *vlog.Descriptor) (*mockHost, *[][]byte) {
	return signHeadHost(desc, nil)
}

func TestLogService_RotateKey_ThroughTheInjectedProvider(t *testing.T) {
	hsm := newHSMProvider()
	desc := &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{hsmKey(t, hsm, vlog.FirstKeyVersion)}}
	host, cmds := rotateHost(desc)
	svc := newTestLogService(t, host, hsm)
	resp, err := svc.RotateKey(acmeCtx(), &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureECDSAP256SHA256})
	if err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	if resp.Key.Version != vlog.FirstKeyVersion+1 || resp.Key.Ref != "hsm:2" {
		t.Fatalf("RotateKey = %+v, want version 2 under the provider's reference", resp.Key)
	}
	subtype, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	if subtype != protocol.VerifiableLogSubtypeRotateKey {
		t.Fatalf("subtype = %d, want rotate key", subtype)
	}
	_, next, record, err := protocol.DecodeVerifiableLogRotateKey(tenantID, body)
	if err != nil || record != nil || next.Ref != "hsm:2" || next.Version != 2 {
		t.Fatalf("decoded rotate = %+v, record %v, %v; want the reference and no record", next, record, err)
	}
}

func TestLogService_RotateKey_SoftwareDefaultCarriesTheRecord(t *testing.T) {
	desc := &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{hsmKey(t, newHSMProvider(), vlog.FirstKeyVersion)}}
	host, cmds := rotateHost(desc)
	svc := newTestLogService(t, host, nil)
	resp, err := svc.RotateKey(acmeCtx(), &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	_, next, record, err := protocol.DecodeVerifiableLogRotateKey(tenantID, body)
	if err != nil || record == nil || record.Version != 2 || next.Ref != vlog.KeyRef(2) || resp.Key.Ref != next.Ref {
		t.Fatalf("decoded rotate = %+v, record %v, %v; want the sealed version-2 record", next, record, err)
	}
}

func TestLogService_RotateKey_Refusals(t *testing.T) {
	ctx := acmeCtx()
	desc := &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256}
	host, cmds := rotateHost(desc)
	providerErr := errors.New("hsm offline")
	svc := newTestLogService(t, host, &staticSignerProvider{createErr: providerErr})
	if _, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519}); !errors.Is(err, providerErr) {
		t.Errorf("provider failure: err = %v", err)
	}
	if _, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: "rot13"}); err == nil {
		t.Error("unknown key type: no error")
	}
	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}, SigningKeyType: vlog.SignatureEd25519}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant rotate: err = %v, want CrossTenantDeniedError", err)
	}
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) { return nil, errors.New("disk") }
	var readErr *ReadError
	if _, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519}); !errors.As(err, &readErr) {
		t.Errorf("descriptor read failure: err = %v, want ReadError", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a refused rotate proposed %d commands", len(*cmds))
	}
}

func TestLogService_Writes_RefusedBeforeGateActive(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: inner, enabled: map[uint64]bool{}}, shardID: 4},
		Databases: noDatabases(t),
		Signers:   &staticSignerProvider{},
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	_, err = svc.Append(acmeCtx(), &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("e")}})
	var inactive *LogFeatureNotActiveError
	if !errors.As(err, &inactive) || inactive.TenantID != "acme" || inactive.ShardID != 4 {
		t.Fatalf("err = %v, want LogFeatureNotActiveError for acme on shard 4", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a gated write proposed %d commands", len(*cmds))
	}
}

// featureHost is a host on which exactly the features in active are active.
type featureHost struct {
	*mockHost
	active map[feature.Feature]bool
}

var _ FeatureGatedHost = (*featureHost)(nil)

func (h *featureHost) FeatureEnabled(_ uint64, f feature.Feature) bool { return h.active[f] }

func TestLogService_KeyWrites_RefusedBeforeKeyFeatureActive(t *testing.T) {
	ctx := acmeCtx()
	desc := &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{hsmKey(t, newHSMProvider(), vlog.FirstKeyVersion)}}
	inner, cmds := rotateHost(desc)
	device := newHSMProvider()
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &featureHost{mockHost: inner, active: map[feature.Feature]bool{featuregate.VerifiableLog: true}}, shardID: 4},
		Databases: noDatabases(t),
		Signers:   device,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	for name, write := range map[string]func() error{
		"create": func() error {
			_, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "o"})
			return err
		},
		"create with key": func() error {
			_, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureEd25519})
			return err
		},
		"rotate key": func() error {
			_, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519})
			return err
		},
	} {
		var inactive *LogFeatureNotActiveError
		if err := write(); !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogKeys || inactive.ShardID != 4 {
			t.Fatalf("%s: err = %v, want LogFeatureNotActiveError for verifiable-log-keys on shard 4", name, err)
		}
	}
	if len(*cmds) != 0 {
		t.Fatalf("a write the replicas cannot all apply proposed %d commands", len(*cmds))
	}
	if len(device.created) != 0 {
		t.Fatalf("a refused write minted %d keys", len(device.created))
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("e")}}); err != nil {
		t.Fatalf("Append under verifiable-log alone: %v", err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("Append proposed %d commands, want 1", len(*cmds))
	}
}

func TestLogService_Append_ReturnsTheFirstIndex(t *testing.T) {
	host, cmds := recordingHost(sm.Result{Value: 12})
	svc := newTestLogService(t, host, nil)
	resp, err := svc.Append(acmeCtx(), &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("a"), []byte("b")}})
	if err != nil || resp.FirstIndex != 12 || resp.Count != 2 {
		t.Fatalf("Append = %+v, %v; want first index 12, count 2", resp, err)
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	_, entries, err := protocol.DecodeVerifiableLogAppend(tenantID, body)
	if err != nil || len(entries) != 2 || !bytes.Equal(entries[1], []byte("b")) {
		t.Fatalf("decoded append = %q, %v", entries, err)
	}
}

// TestLogService_Append_RefusesTheAuditInstance pins that the public Append
// never reaches the audit instance: a client's entry would be chained as a
// genuine audit event, so the audit name is refused before anything is
// proposed.
func TestLogService_Append_RefusesTheAuditInstance(t *testing.T) {
	host, cmds := recordingHost(sm.Result{Value: 1})
	host.syncReadFn = func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
		if _, ok := q.(vlog.DescriptorRequest); ok {
			return &vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Audit: true}, nil
		}
		return nil, errors.New("unexpected read")
	}
	svc := newTestLogService(t, host, nil)
	_, err := svc.Append(acmeCtx(), &AppendRequest{
		LogRef:  LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog},
		Entries: [][]byte{[]byte(`{"tenant_id":"acme","action":"forged"}`)},
	})
	var reserved *vlog.ReservedLogError
	if !errors.As(err, &reserved) || reserved.ID != vlog.AuditLogID("acme") {
		t.Fatalf("err = %v, want ReservedLogError for acme/system/audit", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("a refused audit append proposed %d commands", len(*cmds))
	}
}

func TestLogService_Append_Refusals(t *testing.T) {
	ctx := acmeCtx()

	resolverErr := errors.New("no group")
	svc, _ := NewLogService(LogServiceConfig{Resolver: &fixedShardResolver{err: resolverErr}, Databases: noDatabases(t), Signers: &staticSignerProvider{}})
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("a")}}); !errors.Is(err, resolverErr) {
		t.Errorf("resolver failure: err = %v", err)
	}

	svc = newTestLogService(t, proposeFailureHost(errors.New("raft down")), nil)
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("a")}}); err == nil {
		t.Error("propose failure: no error")
	}

	host, _ := recordingHost(sm.Result{})
	svc = newTestLogService(t, host, nil)
	var encode *EncodeRequestError
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef}); !errors.As(err, &encode) {
		t.Errorf("empty append: err = %v, want EncodeRequestError", err)
	}
	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant append: err = %v, want CrossTenantDeniedError", err)
	}

	// Each state machine log refusal is its typed vlog error, naming the log
	// the request did: a not-found one is the error a read of the same log
	// returns (go-qrdb#912).
	id := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	for reason, want := range map[protocol.LogRefusalReason]error{
		protocol.LogRefusalNotFound:         &vlog.LogNotFoundError{ID: id},
		protocol.LogRefusalExists:           &vlog.LogExistsError{ID: id},
		protocol.LogRefusalCheckpointExists: &vlog.CheckpointExistsError{Size: 7},
		protocol.LogRefusalExpireNotAllowed: &vlog.ExpireNotAllowedError{ID: id},
	} {
		host, _ = recordingHost(sm.Result{Data: protocol.EncodeLogRefusal(reason, 7, "vlog: refused")})
		svc = newTestLogService(t, host, nil)
		if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("a")}}); !reflect.DeepEqual(err, want) {
			t.Errorf("log refusal %d: err = %#v, want %#v", reason, err, want)
		}
	}
	var rejected *CommandRejectedError
	host, _ = recordingHost(sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid, "bad batch")})
	svc = newTestLogService(t, host, nil)
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("a")}}); !errors.As(err, &rejected) {
		t.Errorf("other refusal: err = %v, want CommandRejectedError", err)
	}
}

func TestLogService_ListLogs_ReadsTheCallersDatabase(t *testing.T) {
	want := []vlog.LogID{{TenantID: "acme", Database: "ledger", Log: "events"}}
	var asked vlog.ListRequest
	svc := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
		asked, _ = q.(vlog.ListRequest)
		return want, nil
	}), nil)
	resp, err := svc.ListLogs(acmeCtx(), &ListLogsRequest{Database: "ledger"})
	if err != nil || len(resp.Logs) != 1 || resp.Logs[0] != want[0] {
		t.Fatalf("ListLogs = %+v, %v", resp, err)
	}
	if asked != (vlog.ListRequest{TenantID: "acme", Database: "ledger"}) {
		t.Fatalf("read %+v, want acme's ledger", asked)
	}
}

func TestLogService_ListLogs_Refusals(t *testing.T) {
	ctx := acmeCtx()
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) {
		return nil, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: "n3:4433"}
	}), nil)
	var notLeader *NotLeaderError
	if _, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "ledger"}); !errors.As(err, &notLeader) || notLeader.LeaderID != 3 {
		t.Errorf("not leader: err = %v, want NotLeaderError naming node 3", err)
	}
	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.ListLogs(ctx, &ListLogsRequest{TenantID: "other", Database: "ledger"}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant list: err = %v, want CrossTenantDeniedError", err)
	}
}

func TestLogService_GetEntries_ReturnsThePage(t *testing.T) {
	var asked vlog.GetRequest
	svc := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
		asked, _ = q.(vlog.GetRequest)
		return []vlog.Entry{{Index: 5, Body: []byte("x")}}, nil
	}), nil)
	resp, err := svc.GetEntries(acmeCtx(), &GetEntriesRequest{LogRef: testLogRef, From: 5, Limit: 10})
	if err != nil || len(resp.Entries) != 1 || resp.Entries[0].Index != 5 {
		t.Fatalf("GetEntries = %+v, %v", resp, err)
	}
	if asked.From != 5 || asked.Limit != 10 || asked.ID.TenantID != "acme" {
		t.Fatalf("read %+v", asked)
	}
}

func TestLogService_GetEntries_Refusals(t *testing.T) {
	ctx := acmeCtx()
	fault := errors.New("disk")
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) { return nil, fault }), nil)
	var readErr *ReadError
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: testLogRef}); !errors.As(err, &readErr) || !errors.Is(err, fault) {
		t.Errorf("read failure: err = %v, want ReadError wrapping the fault", err)
	}
	svc = newTestLogService(t, readHost(func(interface{}) (interface{}, error) { return "not entries", nil }), nil)
	var wrongType *unexpectedResultTypeError
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: testLogRef}); !errors.As(err, &wrongType) {
		t.Errorf("wrong answer type: err = %v, want unexpectedResultTypeError", err)
	}
	var badName *vlog.InvalidLogNameError
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: LogRef{Log: "l"}}); !errors.As(err, &badName) {
		t.Errorf("no database: err = %v, want InvalidLogNameError", err)
	}
}

func TestLogService_ProveInclusion_CarriesBothSizes(t *testing.T) {
	proof := [][]byte{{1}, {2}}
	svc := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
		if r, ok := q.(vlog.InclusionRequest); !ok || r.Index != 3 || r.Size != 8 {
			t.Errorf("read %+v", q)
		}
		return proof, nil
	}), nil)
	resp, err := svc.ProveInclusion(acmeCtx(), &InclusionRequest{LogRef: testLogRef, Index: 3, Size: 8})
	if err != nil || resp.Index != 3 || resp.Size != 8 || len(resp.Hashes) != 2 {
		t.Fatalf("ProveInclusion = %+v, %v", resp, err)
	}
}

func TestLogService_ProveInclusion_Refusals(t *testing.T) {
	ctx := acmeCtx()
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) {
		return nil, &vlog.SizeOutOfRangeError{}
	}), nil)
	var readErr *ReadError
	if _, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: testLogRef, Index: 9, Size: 2}); !errors.As(err, &readErr) {
		t.Errorf("out of range: err = %v, want ReadError", err)
	}
	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.ProveInclusion(ctx, &InclusionRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant proof: err = %v, want CrossTenantDeniedError", err)
	}
}

func TestLogService_ProveConsistency_CarriesBothSizes(t *testing.T) {
	svc := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
		if r, ok := q.(vlog.ConsistencyRequest); !ok || r.Size1 != 4 || r.Size2 != 9 {
			t.Errorf("read %+v", q)
		}
		return [][]byte{{7}}, nil
	}), nil)
	resp, err := svc.ProveConsistency(acmeCtx(), &ConsistencyRequest{LogRef: testLogRef, Size1: 4, Size2: 9})
	if err != nil || resp.Size1 != 4 || resp.Size2 != 9 || len(resp.Hashes) != 1 {
		t.Fatalf("ProveConsistency = %+v, %v", resp, err)
	}
}

func TestLogService_ProveConsistency_Refusals(t *testing.T) {
	ctx := acmeCtx()
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) { return [][]string{}, nil }), nil)
	var wrongType *unexpectedResultTypeError
	if _, err := svc.ProveConsistency(ctx, &ConsistencyRequest{LogRef: testLogRef, Size1: 1, Size2: 2}); !errors.As(err, &wrongType) {
		t.Errorf("wrong answer type: err = %v, want unexpectedResultTypeError", err)
	}
	var badName *vlog.InvalidLogNameError
	if _, err := svc.ProveConsistency(ctx, &ConsistencyRequest{LogRef: LogRef{Database: "d/x", Log: "l"}}); !errors.As(err, &badName) {
		t.Errorf("slash in database: err = %v, want InvalidLogNameError", err)
	}
}

func TestLogService_Head_ReadsTheHead(t *testing.T) {
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) {
		return &vlog.Head{Size: 6, Root: []byte{9}}, nil
	}), nil)
	resp, err := svc.Head(acmeCtx(), &HeadRequest{LogRef: testLogRef})
	if err != nil || resp.Head.Size != 6 || !bytes.Equal(resp.Head.Root, []byte{9}) {
		t.Fatalf("Head = %+v, %v", resp, err)
	}
}

func TestLogService_Head_Refusals(t *testing.T) {
	ctx := acmeCtx()
	svc := newTestLogService(t, readHost(func(interface{}) (interface{}, error) {
		return nil, &vlog.LogNotFoundError{}
	}), nil)
	var readErr *ReadError
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: testLogRef}); !errors.As(err, &readErr) {
		t.Errorf("missing log: err = %v, want ReadError", err)
	}
	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant head: err = %v, want CrossTenantDeniedError", err)
	}
}

// signHeadHost answers the descriptor and head reads and records proposals.
func signHeadHost(desc *vlog.Descriptor, head *vlog.Head) (*mockHost, *[][]byte) {
	host, cmds := recordingHost(sm.Result{})
	host.syncReadFn = func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
		switch q.(type) {
		case vlog.DescriptorRequest:
			return desc, nil
		case vlog.HeadRequest:
			return head, nil
		}
		return nil, errors.New("unexpected read")
	}
	return host, cmds
}

// TestLogService_SignHead_RecordsTheCheckpoint signs through an injected
// provider whose key go-qrdb never holds, across a rotation: the head is
// signed by the current version and verifies against the public key the
// descriptor records.
func TestLogService_SignHead_RecordsTheCheckpoint(t *testing.T) {
	hsm := newHSMProvider()
	desc := &vlog.Descriptor{Origin: "db.example.com/events", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{
		hsmKey(t, hsm, vlog.FirstKeyVersion), hsmKey(t, hsm, vlog.FirstKeyVersion+1),
	}}
	root := bytes.Repeat([]byte{4}, 32)
	host, cmds := signHeadHost(desc, &vlog.Head{Size: 3, Root: root})
	svc := newTestLogService(t, host, hsm)

	resp, err := svc.SignHead(acmeCtx(), &SignHeadRequest{LogRef: testLogRef})
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	pub, err := desc.Keys[1].Public()
	if err != nil {
		t.Fatalf("Public: %v", err)
	}
	if err := vlog.VerifyHead(pub, desc.Origin, resp.Head); err != nil {
		t.Fatalf("signed head does not verify: %v", err)
	}
	if err := desc.VerifyHead(resp.Head); err != nil || resp.Head.KeyVersion != 2 {
		t.Fatalf("Descriptor.VerifyHead = %v, key version %d; want version 2 accepted", err, resp.Head.KeyVersion)
	}
	if hsm.asked[0].KeyRef != "hsm:2" || hsm.asked[0].KeyVersion != 2 || hsm.asked[0].TenantID != "acme" {
		t.Fatalf("signer asked for %+v", hsm.asked[0])
	}
	subtype, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	if subtype != protocol.VerifiableLogSubtypeCheckpoint {
		t.Fatalf("subtype = %d, want checkpoint", subtype)
	}
	_, size, gotRoot, note, err := protocol.DecodeVerifiableLogCheckpoint(tenantID, body)
	if err != nil || size != 3 || !bytes.Equal(gotRoot, root) || !bytes.Equal(note, resp.Checkpoint) {
		t.Fatalf("decoded checkpoint = %d, %x, %q, %v", size, gotRoot, note, err)
	}
}

func TestLogService_SignHead_Refusals(t *testing.T) {
	ctx := acmeCtx()
	hsm := newHSMProvider()
	desc := &vlog.Descriptor{Origin: "o", Keys: []vlog.HeadKey{hsmKey(t, hsm, vlog.FirstKeyVersion)}}
	head := &vlog.Head{Size: 1, Root: bytes.Repeat([]byte{1}, 32)}

	providerErr := errors.New("hsm offline")
	host, cmds := signHeadHost(desc, head)
	svc := newTestLogService(t, host, &staticSignerProvider{err: providerErr})
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); !errors.Is(err, providerErr) {
		t.Errorf("provider failure: err = %v", err)
	}

	host, _ = signHeadHost(nil, head)
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) { return nil, errors.New("disk") }
	svc = newTestLogService(t, host, nil)
	var readErr *ReadError
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); !errors.As(err, &readErr) {
		t.Errorf("descriptor read failure: err = %v, want ReadError", err)
	}

	host, _ = signHeadHost(desc, nil)
	host.syncReadFn = func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
		if _, ok := q.(vlog.DescriptorRequest); ok {
			return desc, nil
		}
		return nil, errors.New("disk")
	}
	svc = newTestLogService(t, host, nil)
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); !errors.As(err, &readErr) {
		t.Errorf("head read failure: err = %v, want ReadError", err)
	}

	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant sign: err = %v, want CrossTenantDeniedError", err)
	}

	// A log with no head-signing key has nothing to sign with.
	host, _ = signHeadHost(&vlog.Descriptor{Origin: "o"}, head)
	svc = newTestLogService(t, host, hsm)
	var notFound *vlog.KeyNotFoundError
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); !errors.As(err, &notFound) {
		t.Errorf("no key: err = %v, want KeyNotFoundError", err)
	}

	// A signer over another key, or reporting another version, is refused
	// before its head is recorded.
	other := newHSMProvider()
	hsmKey(t, other, vlog.FirstKeyVersion)
	stale := newHSMProvider()
	hsmKey(t, stale, vlog.FirstKeyVersion)
	staleSigner, err := stale.HeadSigner(ctx, vlog.HeadSignerRequest{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log, KeyRef: "hsm:1"})
	if err != nil {
		t.Fatalf("HeadSigner: %v", err)
	}
	rotated := &vlog.Descriptor{Origin: "o", Keys: []vlog.HeadKey{desc.Keys[0], hsmKey(t, hsm, vlog.FirstKeyVersion+1)}}
	for name, c := range map[string]struct {
		desc    *vlog.Descriptor
		signers vlog.HeadSignerProvider
	}{
		"another key":     {desc, other},
		"another version": {rotated, &staticSignerProvider{signer: staleSigner}},
	} {
		h, recorded := signHeadHost(c.desc, head)
		if _, err := newTestLogService(t, h, c.signers).SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); err == nil {
			t.Errorf("%s: no error", name)
		}
		if len(*recorded) != 0 {
			t.Errorf("%s: proposed %d commands", name, len(*recorded))
		}
	}
	if len(*cmds) != 0 {
		t.Fatalf("a refused sign proposed %d commands", len(*cmds))
	}
}

func TestLogService_ExpireBodies_ReturnsTheCount(t *testing.T) {
	host, cmds := recordingHost(sm.Result{Value: 5})
	svc := newTestLogService(t, host, nil)
	resp, err := svc.ExpireBodies(acmeCtx(), &ExpireBodiesRequest{LogRef: testLogRef, Cutoff: 5})
	if err != nil || resp.Expired != 5 {
		t.Fatalf("ExpireBodies = %+v, %v", resp, err)
	}
	_, tenantID, body := decodeLogCommand(t, (*cmds)[0])
	if _, cutoff, err := protocol.DecodeVerifiableLogExpireBodies(tenantID, body); err != nil || cutoff != 5 {
		t.Fatalf("decoded cutoff = %d, %v", cutoff, err)
	}
}

func TestLogService_ExpireBodies_Refusals(t *testing.T) {
	ctx := acmeCtx()
	refusal := protocol.EncodeAppError(protocol.AppErrorConflict, "vlog: bodies may not expire")
	host, _ := recordingHost(sm.Result{Data: refusal})
	svc := newTestLogService(t, host, nil)
	var proposeErr *ProposeError
	var conflict *CommandConflictError
	if _, err := svc.ExpireBodies(ctx, &ExpireBodiesRequest{LogRef: testLogRef, Cutoff: 1}); !errors.As(err, &proposeErr) || !errors.As(err, &conflict) {
		t.Errorf("refused apply: err = %v, want ProposeError wrapping CommandConflictError", err)
	}

	var crossTenant *tenant.CrossTenantDeniedError
	if _, err := svc.ExpireBodies(ctx, &ExpireBodiesRequest{LogRef: LogRef{TenantID: "other", Database: "d", Log: "l"}}); !errors.As(err, &crossTenant) {
		t.Errorf("cross-tenant expire: err = %v, want CrossTenantDeniedError", err)
	}
	var badName *vlog.InvalidLogNameError
	if _, err := svc.ExpireBodies(ctx, &ExpireBodiesRequest{LogRef: LogRef{Database: "d"}}); !errors.As(err, &badName) {
		t.Errorf("no log name: err = %v, want InvalidLogNameError", err)
	}
}

// TestLogService_DropDatabaseLogs_ProposesUntilNothingRemains proves the
// reclaim of a dropped database on its raft group proposes the bounded
// drop-database command, carrying the dropped incarnation, again until an
// apply deletes nothing, and that a refused apply is returned.
func TestLogService_DropDatabaseLogs_ProposesUntilNothingRemains(t *testing.T) {
	deletes := []uint64{uint64(vlog.MaxPrunePerCommand), 3, 0}
	var cmds [][]byte
	propose := func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		cmds = append(cmds, append([]byte(nil), cmd...))
		v := deletes[0]
		deletes = deletes[1:]
		return sm.Result{Value: v}, nil
	}
	host := &mockHost{
		syncProposeFn: propose,
		proposeWithModeFn: func(ctx context.Context, shard uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			return propose(ctx, shard, cmd)
		},
		syncReadFn: oneLogListed,
	}
	svc := newTestLogService(t, host, nil).(*logService)
	if err := svc.DropDatabaseLogs(acmeCtx(), "acme", testLogRef.Database, "inc-1"); err != nil {
		t.Fatalf("DropDatabaseLogs: %v", err)
	}
	if len(cmds) != 3 {
		t.Fatalf("proposed %d commands, want 3 (until an apply deletes nothing)", len(cmds))
	}
	for _, cmd := range cmds {
		subtype, tenantID, body := decodeLogCommand(t, cmd)
		database, incarnation, err := protocol.DecodeVerifiableLogDropDatabase(tenantID, body)
		if subtype != protocol.VerifiableLogSubtypeDropDatabase || tenantID != "acme" || err != nil || database != testLogRef.Database || incarnation != "inc-1" {
			t.Fatalf("decoded drop = %d, %q, %q, %q, %v", subtype, tenantID, database, incarnation, err)
		}
	}

	refusal := protocol.EncodeAppError(protocol.AppErrorConflict, "vlog: refused")
	refusing, _ := recordingHost(sm.Result{Data: refusal})
	refusing.syncReadFn = oneLogListed
	var conflict *CommandConflictError
	if err := newTestLogService(t, refusing, nil).(*logService).DropDatabaseLogs(acmeCtx(), "acme", testLogRef.Database, "inc-1"); !errors.As(err, &conflict) {
		t.Fatalf("refused drop = %v; want CommandConflictError", err)
	}
}

// oneLogListed answers a list read with one log of the database named.
func oneLogListed(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
	req, ok := query.(vlog.ListRequest)
	if !ok {
		return nil, errors.New("unexpected read")
	}
	return []vlog.LogID{{TenantID: req.TenantID, Database: req.Database, Log: "l"}}, nil
}

// TestLogService_DropDatabaseLogs_UntenantedActsOnTheSystemTenant proves
// DropDatabaseLogs and CheckDropDatabaseLogs of a database with no tenant
// list and delete the logs filed under the system tenant, where the log
// service keeps an untenanted database's logs (routingTenant).
func TestLogService_DropDatabaseLogs_UntenantedActsOnTheSystemTenant(t *testing.T) {
	var listed []string
	var cmds [][]byte
	deletes := []uint64{1, 0}
	propose := func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		cmds = append(cmds, append([]byte(nil), cmd...))
		v := deletes[0]
		deletes = deletes[1:]
		return sm.Result{Value: v}, nil
	}
	host := &mockHost{
		syncProposeFn: propose,
		proposeWithModeFn: func(ctx context.Context, shard uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			return propose(ctx, shard, cmd)
		},
		syncReadFn: func(ctx context.Context, shard uint64, query interface{}) (interface{}, error) {
			if req, ok := query.(vlog.ListRequest); ok {
				listed = append(listed, req.TenantID)
			}
			return oneLogListed(ctx, shard, query)
		},
	}
	svc := newTestLogService(t, host, nil).(*logService)
	if err := svc.CheckDropDatabaseLogs(context.Background(), "", testLogRef.Database); err != nil {
		t.Fatalf("CheckDropDatabaseLogs: %v", err)
	}
	if err := svc.DropDatabaseLogs(context.Background(), "", testLogRef.Database, "inc-1"); err != nil {
		t.Fatalf("DropDatabaseLogs: %v", err)
	}
	if len(listed) != 2 || listed[0] != tenantid.System || listed[1] != tenantid.System {
		t.Fatalf("listed tenants = %q; want the system tenant for the check and the drop", listed)
	}
	if len(cmds) != 2 {
		t.Fatalf("proposed %d commands, want 2 (until an apply deletes nothing)", len(cmds))
	}
	for _, cmd := range cmds {
		_, tenantID, body := decodeLogCommand(t, cmd)
		database, _, err := protocol.DecodeVerifiableLogDropDatabase(tenantID, body)
		if tenantID != tenantid.System || err != nil || database != testLogRef.Database {
			t.Fatalf("decoded drop = %q, %q, %v; want the system tenant's %q", tenantID, database, err, testLogRef.Database)
		}
	}
}

// TestLogService_DropDatabaseLogs_GroupWithNoLogCaseHasNoneToReclaim proves
// a drop whose group's state machine has no verifiable-log case at all (the
// opt-in "kv" engine refuses every log request as an unsupported query type)
// checks and reclaims nothing and proposes nothing: such a group holds no
// log. Any other read refusal (an invalid query naming a missing resource)
// still refuses the drop.
func TestLogService_DropDatabaseLogs_GroupWithNoLogCaseHasNoneToReclaim(t *testing.T) {
	for _, tenantID := range []string{"", "tenant-delta"} {
		proposed := 0
		host := &mockHost{
			syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
				proposed++
				return sm.Result{}, nil
			},
			syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) {
				return nil, &fakeUnsupportedQueryTypeError{unsupported: true}
			},
		}
		svc := newTestLogService(t, host, nil).(*logService)
		if err := svc.CheckDropDatabaseLogs(context.Background(), tenantID, testLogRef.Database); err != nil {
			t.Fatalf("tenant %q: CheckDropDatabaseLogs: %v", tenantID, err)
		}
		if err := svc.DropDatabaseLogs(context.Background(), tenantID, testLogRef.Database, "inc-1"); err != nil {
			t.Fatalf("tenant %q: DropDatabaseLogs: %v", tenantID, err)
		}
		if proposed != 0 {
			t.Fatalf("tenant %q: proposed %d commands, want none", tenantID, proposed)
		}
	}

	refusal := &fakeUnsupportedQueryTypeError{unsupported: false}
	host := &mockHost{
		syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) { return nil, refusal },
	}
	svc := newTestLogService(t, host, nil).(*logService)
	if err := svc.DropDatabaseLogs(context.Background(), "", testLogRef.Database, "inc-1"); !errors.Is(err, refusal) {
		t.Fatalf("DropDatabaseLogs = %v; want the read refusal %v", err, refusal)
	}
}

// dropGateOffHost is a raft host on which every feature but
// featuregate.VerifiableLogDrop is active.
type dropGateOffHost struct{ *mockHost }

func (h *dropGateOffHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.VerifiableLogDrop
}

// TestLogService_DropDatabaseLogs_GateOff proves a drop on a group where
// featuregate.VerifiableLogDrop is not active proposes nothing: a database
// with logs is refused with the gate's typed error (before and inside the
// teardown), and one with no logs needs no proposal and succeeds.
func TestLogService_DropDatabaseLogs_GateOff(t *testing.T) {
	for _, listed := range []bool{true, false} {
		inner, cmds := recordingHost(sm.Result{})
		inner.syncReadFn = func(ctx context.Context, shard uint64, query interface{}) (interface{}, error) {
			if listed {
				return oneLogListed(ctx, shard, query)
			}
			return []vlog.LogID{}, nil
		}
		built, err := NewLogService(LogServiceConfig{
			Resolver:  &fixedShardResolver{host: &dropGateOffHost{mockHost: inner}, shardID: 4},
			Databases: noDatabases(t),
			Signers:   &staticSignerProvider{},
		})
		if err != nil {
			t.Fatalf("NewLogService: %v", err)
		}
		svc := built.(*logService)
		for name, drop := range map[string]func() error{
			"check": func() error { return svc.CheckDropDatabaseLogs(acmeCtx(), "acme", testLogRef.Database) },
			"drop":  func() error { return svc.DropDatabaseLogs(acmeCtx(), "acme", testLogRef.Database, "inc-1") },
		} {
			err := drop()
			var inactive *LogFeatureNotActiveError
			if listed && (!errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogDrop) {
				t.Fatalf("%s with logs = %v; want LogFeatureNotActiveError for %s", name, err, featuregate.VerifiableLogDrop)
			}
			if !listed && err != nil {
				t.Fatalf("%s with no logs = %v; want nil", name, err)
			}
		}
		if len(*cmds) != 0 {
			t.Fatalf("a drop with the gate off proposed %d commands (logs listed %v), want none", len(*cmds), listed)
		}
	}
}

// stubLogReclaimer records every reclaim and check and returns err / checkErr.
type stubLogReclaimer struct {
	calls    [][2]string
	checks   int
	inTear   []bool
	err      error
	checkErr error
	svc      *DatabaseService
	// createChecks records each CheckCreateDatabaseLogs (tenant, name);
	// createErr is what it returns.
	createChecks [][2]string
	createErr    error
}

func (r *stubLogReclaimer) DropDatabaseLogs(_ context.Context, tenantID, name, _ string) error {
	r.calls = append(r.calls, [2]string{tenantID, name})
	if r.svc != nil {
		// Inside the fenced teardown the database is still in the catalog,
		// fenced: its name is not released yet.
		_, err := r.svc.manager.Get(name)
		var dropping *database.DroppingError
		r.inTear = append(r.inTear, errors.As(err, &dropping))
	}
	return r.err
}

func (r *stubLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	r.checks++
	return r.checkErr
}

func (r *stubLogReclaimer) CheckCreateDatabaseLogs(_ context.Context, tenantID, name string) error {
	r.createChecks = append(r.createChecks, [2]string{tenantID, name})
	return r.createErr
}

func TestDatabaseService_OnlyABarrierCreateChecksForExistingLogs(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	r := &stubLogReclaimer{createErr: &DatabaseLogsExistError{TenantID: tenantid.System, Database: "sealed", Logs: 2}}
	svc.SetLogReclaimer(r)
	if _, err := svc.Create(testDBConfig("plain")); err != nil {
		t.Fatalf("Create of a database without a barrier: %v", err)
	}
	if len(r.createChecks) != 0 {
		t.Fatalf("a create without a barrier checked for logs: %v", r.createChecks)
	}
	cfg := testDBConfig("sealed")
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	_, err := svc.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte(barrierDatabasePass)))
	if exists, ok := errors.AsType[*DatabaseLogsExistError](err); !ok || exists.Logs != 2 {
		t.Fatalf("barrier create over a refusing check = %v; want the DatabaseLogsExistError", err)
	}
	if len(r.createChecks) != 1 || r.createChecks[0] != [2]string{"", "sealed"} {
		t.Fatalf("create checks = %v; want one for the untenanted name", r.createChecks)
	}
	if _, err := svc.Get("sealed"); err == nil {
		t.Fatal("a refused barrier create left a catalog record")
	}
}

// TestDatabaseService_DropOfAnUntenantedDatabaseReclaimsItsLogs proves an
// admin Drop of a database created with no tenant checks and reclaims its
// verifiable logs (the reclaimer files them under the system tenant), so a
// re-created database of the same name starts with none.
func TestDatabaseService_DropOfAnUntenantedDatabaseReclaimsItsLogs(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	r := &stubLogReclaimer{svc: svc}
	svc.SetLogReclaimer(r)
	if _, err := svc.Create(testDBConfig("plain")); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := svc.Drop(context.Background(), "plain"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	if len(r.calls) != 1 || r.calls[0] != [2]string{"", "plain"} || r.checks != 1 {
		t.Fatalf("reclaims = %v, checks %d; want one of each for the untenanted database plain", r.calls, r.checks)
	}
}

// TestDatabaseService_DropReclaimsTheDatabasesLogs proves Drop and
// DropForTenant reclaim the dropped database's verifiable logs inside the
// manager's fenced teardown, before the name is released; that a failed
// reclaim leaves the database droppable on retry; and that a refused check
// refuses the drop with nothing fenced.
func TestDatabaseService_DropReclaimsTheDatabasesLogs(t *testing.T) {
	ctx := tenantCtx("tenant-delta")
	for _, admin := range []bool{false, true} {
		svc := newTestDatabaseService(t).(*DatabaseService)
		r := &stubLogReclaimer{svc: svc}
		svc.SetLogReclaimer(r)
		if _, err := svc.CreateForTenant(ctx, testDBConfig("logged")); err != nil {
			t.Fatalf("CreateForTenant: %v", err)
		}
		drop := func() error {
			if admin {
				return svc.Drop(context.Background(), "logged")
			}
			return svc.DropForTenant(ctx, "logged")
		}
		if err := drop(); err != nil {
			t.Fatalf("drop (admin %v): %v", admin, err)
		}
		if len(r.calls) != 1 || r.calls[0] != [2]string{"tenant-delta", "logged"} || r.checks != 1 {
			t.Fatalf("reclaims (admin %v) = %v, checks %d; want one of each for tenant-delta/logged", admin, r.calls, r.checks)
		}
		if !r.inTear[0] {
			t.Fatalf("reclaim (admin %v) ran after the database left the catalog; want it inside the fenced teardown", admin)
		}
		if _, err := svc.Get("logged"); err == nil {
			t.Fatalf("the database survived its drop (admin %v)", admin)
		}

		// A failed reclaim fails the drop and leaves the database fenced
		// in the catalog, so a retry finishes it.
		failing := &stubLogReclaimer{err: errors.New("reclaim refused")}
		svc.SetLogReclaimer(failing)
		if _, err := svc.CreateForTenant(ctx, testDBConfig("logged")); err != nil {
			t.Fatalf("CreateForTenant again: %v", err)
		}
		if err := drop(); !errors.Is(err, failing.err) {
			t.Fatalf("drop with a failing reclaim (admin %v) = %v; want the reclaim error", admin, err)
		}
		var dropping *database.DroppingError
		if _, err := svc.manager.Get("logged"); !errors.As(err, &dropping) {
			t.Fatalf("after a failed reclaim (admin %v) Get = %v; want the database still fenced", admin, err)
		}
		retry := &stubLogReclaimer{}
		svc.SetLogReclaimer(retry)
		if err := drop(); err != nil {
			t.Fatalf("retried drop (admin %v): %v", admin, err)
		}
		if len(retry.calls) != 1 {
			t.Fatalf("retried drop (admin %v) reclaimed %d times, want once", admin, len(retry.calls))
		}

		// A refused check refuses the drop before anything is fenced.
		refusing := &stubLogReclaimer{checkErr: &LogFeatureNotActiveError{TenantID: "tenant-delta", Feature: featuregate.VerifiableLogDrop}}
		svc.SetLogReclaimer(refusing)
		if _, err := svc.CreateForTenant(ctx, testDBConfig("logged")); err != nil {
			t.Fatalf("CreateForTenant a third time: %v", err)
		}
		var inactive *LogFeatureNotActiveError
		if err := drop(); !errors.As(err, &inactive) {
			t.Fatalf("drop with the gate off (admin %v) = %v; want LogFeatureNotActiveError", admin, err)
		}
		if len(refusing.calls) != 0 {
			t.Fatalf("a refused check (admin %v) still reclaimed", admin)
		}
		if _, err := svc.manager.Get("logged"); err != nil {
			t.Fatalf("a refused drop (admin %v) left the database unreachable: %v", admin, err)
		}
	}
}

// fenceGroup is a tenant group that applies log commands the way both
// state-machine families do: an OpGuarded command's compares are read from
// the group's own store (protocol.OpenGuarded) and its inner command applies
// only when they hold; an OpVerifiableLog command applies through
// statemachine.ApplyVerifiableLog over one store and one vlog.Chain. Its
// markers holds what a KeyspaceReclaimService writes there for a database's
// drop fence, so a database.Manager wired to it marks, fences and
// re-marks the same store the log commands are guarded against.
type fenceGroup struct {
	mu    sync.Mutex
	store *memory.MemoryStorage
	logs  *vlog.Chain
}

func newFenceGroup(t *testing.T) *fenceGroup {
	t.Helper()
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	return &fenceGroup{store: store, logs: vlog.NewChain()}
}

func (g *fenceGroup) host(t *testing.T) *mockHost {
	return &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			g.mu.Lock()
			defer g.mu.Unlock()
			if len(cmd) > 0 && cmd[0] == protocol.OpGuarded {
				inner, refusal, err := protocol.OpenGuarded(cmd[1:], g.store.Get)
				if err != nil {
					return sm.Result{}, err
				}
				if refusal != nil {
					return sm.Result{Data: refusal}, nil
				}
				cmd = inner
			}
			if len(cmd) == 0 || cmd[0] != protocol.OpVerifiableLog {
				t.Errorf("group got opcode %v, want OpVerifiableLog", cmd)
				return sm.Result{}, errors.New("not a log command")
			}
			g.logs.BeginUpdate()
			return statemachine.ApplyVerifiableLog(g.logs, g.store, g.store, cmd[1:])
		},
		syncReadFn: func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
			g.mu.Lock()
			defer g.mu.Unlock()
			req, ok := q.(vlog.Request)
			if !ok {
				t.Errorf("group read %T, want a vlog.Request", q)
				return nil, errors.New("not a log read")
			}
			return vlog.Read(g.store, req)
		},
	}
}

// marker returns the drop-fence marker the group holds for acme's name.
func (g *fenceGroup) marker(t *testing.T, tenantID, name string) []byte {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	v, err := g.store.Get([]byte(DropFenceKey(tenantID, name)))
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	return v
}

// markerReclaimer is the database.KeyspaceReclaimer a Manager marks a
// database's incarnation through, writing the drop-fence marker into one
// store the way KeyspaceReclaimService does into the group holding the
// database's data. It reclaims nothing else.
type markerReclaimer struct {
	mu    *sync.Mutex
	store *memory.MemoryStorage
}

func (r markerReclaimer) ReclaimDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

func (r markerReclaimer) FenceDatabaseKeyspace(_ context.Context, tenantID, db, _, claim string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.store.Set([]byte(DropFenceKey(tenantID, db)), dropFenceTombstoneFor(claim))
}

func (r markerReclaimer) UnfenceDatabaseKeyspace(_ context.Context, tenantID, db, incarnation, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := []byte(DropFenceKey(tenantID, db))
	if incarnation == "" {
		return r.store.Delete(key)
	}
	return r.store.Set(key, []byte(incarnation))
}

// pausingSigners is a hardware-shaped HeadSignerProvider whose CreateKey
// reports it has been entered and then waits for release, so a test can
// drop and recreate the log's database while a create is minting its key.
type pausingSigners struct {
	*hsmProvider
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func newPausingSigners() *pausingSigners {
	return &pausingSigners{hsmProvider: newHSMProvider(), entered: make(chan struct{}), release: make(chan struct{})}
}

// pausingHeadSigners is a hardware-shaped HeadSignerProvider whose head
// signers' Sign reports it has been entered and then waits for release, so a
// test can drop and recreate the log's database while a SignHead is signing.
type pausingHeadSigners struct {
	*hsmProvider
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newPausingHeadSigners() *pausingHeadSigners {
	return &pausingHeadSigners{hsmProvider: newHSMProvider(), entered: make(chan struct{}), release: make(chan struct{})}
}

func (p *pausingHeadSigners) HeadSigner(ctx context.Context, req vlog.HeadSignerRequest) (vlog.HeadSigner, error) {
	signer, err := p.hsmProvider.HeadSigner(ctx, req)
	if err != nil {
		return nil, err
	}
	return &pausingHeadSigner{HeadSigner: signer, p: p}, nil
}

// pausingHeadSigner pauses only the first Sign of its provider.
type pausingHeadSigner struct {
	vlog.HeadSigner
	p *pausingHeadSigners
}

func (s *pausingHeadSigner) Sign(ctx context.Context, msg []byte) ([]byte, error) {
	s.p.once.Do(func() {
		close(s.p.entered)
		<-s.p.release
	})
	return s.HeadSigner.Sign(ctx, msg)
}

func (p *pausingSigners) CreateKey(ctx context.Context, req vlog.CreateKeyRequest) (vlog.CreatedKey, error) {
	p.once.Do(func() {
		close(p.entered)
		<-p.release
	})
	return p.hsmProvider.CreateKey(ctx, req)
}

// newFencedLogService composes a LogService over g for acme, with a
// database.Manager whose incarnations are marked in g's store and whose
// drops reclaim through the service.
func newFencedLogService(t *testing.T, g *fenceGroup, signers vlog.HeadSignerProvider) (LogService, *database.Manager) {
	t.Helper()
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: g.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   signers,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	mgr.SetLogReclaimer(svc.(*logService))
	return svc, mgr
}

// createAcmeLedger creates acme's database "ledger" and returns its
// incarnation, which must be its own.
func createAcmeLedger(t *testing.T, mgr *database.Manager) string {
	t.Helper()
	db, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "ledger", Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create acme/ledger: %v", err)
	}
	if db.Incarnation() == "" {
		t.Fatal("acme/ledger has no incarnation; want one marked in the group")
	}
	return db.Incarnation()
}

// TestLogService_CreatePausedAcrossDropAndRecreateIsRefused proves a create
// admitted under one incarnation of a database, paused in the signer while
// the database is dropped and created again, is refused by the group with
// *database.DroppingError and leaves no log or key for the successor.
func TestLogService_CreatePausedAcrossDropAndRecreateIsRefused(t *testing.T) {
	g := newFenceGroup(t)
	signers := newPausingSigners()
	svc, mgr := newFencedLogService(t, g, signers)
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)

	done := make(chan error, 1)
	go func() {
		_, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events", SigningKeyType: vlog.SignatureEd25519})
		done <- err
	}()
	<-signers.entered
	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	second := createAcmeLedger(t, mgr)
	if second == first {
		t.Fatalf("recreated acme/ledger kept incarnation %q", first)
	}
	if got := g.marker(t, "acme", "ledger"); string(got) != second {
		t.Fatalf("marker = %q, want the successor's incarnation %q", got, second)
	}
	close(signers.release)

	var dropping *database.DroppingError
	if err := <-done; !errors.As(err, &dropping) || dropping.Name != "ledger" || dropping.TenantID != "acme" {
		t.Fatalf("paused CreateLog = %v, want DroppingError for acme/ledger", err)
	}
	id := vlog.LogID{TenantID: "acme", Database: "ledger", Log: "events"}
	g.mu.Lock()
	_, err := vlog.ReadDescriptor(g.store, id)
	g.mu.Unlock()
	var notFound *vlog.LogNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("descriptor after the refused create = %v, want LogNotFoundError", err)
	}
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: testLogRef}); !errors.As(err, &notFound) {
		t.Fatalf("Head in the successor = %v, want LogNotFoundError", err)
	}
	listed, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "ledger"})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs in the successor = %v, %v; want no log", listed, err)
	}
	// The successor's own create is admitted under its incarnation.
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"})
	if err != nil {
		t.Fatalf("CreateLog in the successor: %v", err)
	}
	g.mu.Lock()
	desc, err := vlog.ReadDescriptor(g.store, created.ID)
	g.mu.Unlock()
	if err != nil || desc.Incarnation != second || len(desc.Keys) != 0 {
		t.Fatalf("successor's log = %+v, %v; want incarnation %q and no key", desc, err, second)
	}
}

// TestLogService_SignHeadPausedAcrossDropAndRecreateIsRefused proves a
// SignHead admitted under one incarnation of a database, paused in its signer
// while the database is dropped and created again with an empty log of the
// same name (same size and root), is refused with *database.DroppingError
// and lands no checkpoint in the successor's log.
func TestLogService_SignHeadPausedAcrossDropAndRecreateIsRefused(t *testing.T) {
	g := newFenceGroup(t)
	signers := newPausingHeadSigners()
	svc, mgr := newFencedLogService(t, g, signers)
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)
	create := func() {
		t.Helper()
		if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events", SigningKeyType: vlog.SignatureEd25519}); err != nil {
			t.Fatalf("CreateLog: %v", err)
		}
	}
	create()

	done := make(chan error, 1)
	go func() {
		_, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef})
		done <- err
	}()
	<-signers.entered
	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	second := createAcmeLedger(t, mgr)
	if second == first {
		t.Fatalf("recreated acme/ledger kept incarnation %q", first)
	}
	create()
	close(signers.release)

	var dropping *database.DroppingError
	if err := <-done; !errors.As(err, &dropping) || dropping.Name != "ledger" || dropping.TenantID != "acme" {
		t.Fatalf("paused SignHead = %v, want DroppingError for acme/ledger", err)
	}
	id := vlog.LogID{TenantID: "acme", Database: "ledger", Log: "events"}
	g.mu.Lock()
	note, err := vlog.ReadCheckpoint(g.store, id, 0)
	g.mu.Unlock()
	if err != nil || len(note) != 0 {
		t.Fatalf("successor's checkpoint at size 0 after the refused SignHead = %q, %v; want none", note, err)
	}
	// The successor's own SignHead is admitted under its incarnation.
	if _, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: testLogRef}); err != nil {
		t.Fatalf("SignHead in the successor: %v", err)
	}
	g.mu.Lock()
	note, err = vlog.ReadCheckpoint(g.store, id, 0)
	g.mu.Unlock()
	if err != nil || len(note) == 0 {
		t.Fatalf("successor's checkpoint after its own SignHead = %q, %v; want one", note, err)
	}
}

// TestLogService_BarrierTenantNamedDatabaseIsFencedInItsHomeGroup proves a
// barrier tenant's named database, whose logs are proposed to the tenant's
// home group and whose marker the drop fence keeps in that same group
// (storeResolver.FenceTarget, go-qrdb#1655), creates a log while live, and
// that a write admitted under it is refused once it is dropped and created
// again. The system shard, which holds the marker of a prefix tenant's
// database, is never written.
func TestLogService_BarrierTenantNamedDatabaseIsFencedInItsHomeGroup(t *testing.T) {
	home := newFenceGroup(t)
	system := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &home.mu, store: home.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	mgr.SetLogReclaimer(svc.(*logService))
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)
	if got := home.marker(t, "acme", "ledger"); string(got) != first {
		t.Fatalf("home group marker = %q, want the live incarnation %q", got, first)
	}

	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"})
	if err != nil {
		t.Fatalf("CreateLog in the live database: %v", err)
	}
	if created.ID.Database != "ledger" {
		t.Fatalf("created %+v, want a log of acme/ledger", created.ID)
	}
	// A handle admitted under the first incarnation.
	old, err := svc.(*logService).admit(ctx, created.ID, nil)
	if err != nil {
		t.Fatalf("admit under the live incarnation: %v", err)
	}
	if old.incarnation != first {
		t.Fatalf("admitted incarnation = %q, want %q", old.incarnation, first)
	}

	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	second := createAcmeLedger(t, mgr)
	if second == first {
		t.Fatalf("recreated acme/ledger kept incarnation %q", first)
	}

	res, err := old.proposeCmd(ctx, []byte{protocol.OpVerifiableLog})
	if err == nil {
		err = checkResultError(res)
	}
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) || dropping.Name != "ledger" || dropping.TenantID != "acme" {
		t.Fatalf("write admitted before the drop = %v, want DroppingError for acme/ledger", err)
	}
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); err != nil {
		t.Fatalf("CreateLog in the recreated database: %v", err)
	}
	if got := system.marker(t, "acme", "ledger"); got != nil {
		t.Fatalf("system shard marker = %q, want none: the barrier tenant's group holds it", got)
	}
}

// storeLogFenceInit is the LogFenceInitializer KeyspaceReclaimService is,
// over one group's store: it writes the incarnation as the database's log
// marker only when the marker is absent.
type storeLogFenceInit struct {
	mu    *sync.Mutex
	store *memory.MemoryStorage
	calls int
}

func (i *storeLogFenceInit) InitDatabaseLogFence(_ context.Context, tenantID, db, incarnation string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.calls++
	key := []byte(DropFenceKey(tenantID, db))
	if v, err := i.store.Get(key); err != nil || v != nil {
		return err
	}
	return i.store.Set(key, []byte(incarnation))
}

// TestLogService_PreUpgradeDatabaseLogFenceIsInitializedAtFirstLogWrite
// proves a barrier tenant's database created before its logs were fenced
// in its home group -- no marker there -- is refused every log write
// without a LogFenceInitializer (Codex round 1 P1 at 9428bf8de4), and with
// one has its marker initialized to the live incarnation at the first
// write, once per incarnation.
func TestLogService_PreUpgradeDatabaseLogFenceIsInitializedAtFirstLogWrite(t *testing.T) {
	home := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &home.mu, store: home.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)
	// The pre-upgrade shape: no log marker in the group holding the logs.
	home.mu.Lock()
	err = home.store.Delete([]byte(DropFenceKey("acme", "ledger")))
	home.mu.Unlock()
	if err != nil {
		t.Fatalf("delete the home group marker: %v", err)
	}

	var dropping *database.DroppingError
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); !errors.As(err, &dropping) {
		t.Fatalf("CreateLog with no initializer = %v, want DroppingError (the absent marker refuses the guard)", err)
	}
	fenceInit := &storeLogFenceInit{mu: &home.mu, store: home.store}
	svc.(*logService).SetLogFenceInitializer(fenceInit)
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); err != nil {
		t.Fatalf("CreateLog in a pre-upgrade database = %v, want it admitted under %q", err, first)
	}
	if got := home.marker(t, "acme", "ledger"); string(got) != first {
		t.Fatalf("home group marker = %q, want the live incarnation %q", got, first)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("e")}}); err != nil {
		t.Fatalf("Append after the marker was initialized: %v", err)
	}
	if fenceInit.calls != 1 {
		t.Fatalf("initializer asked %d times, want once per incarnation", fenceInit.calls)
	}
}

// homeGroupKV is a fenceGroup's store seen as the ReclaimKV a barrier
// tenant's home group is to KeyspaceReclaimService: the log fence marker the
// group's state machine reads (OpenGuarded) is the one the reclaim service
// writes. The home group only ever holds the log marker, never a reclaim
// target, so ListAll is refused rather than answered empty.
type homeGroupKV struct {
	mu    *sync.Mutex
	store *memory.MemoryStorage
}

func (h homeGroupKV) get(key string) ([]byte, bool, error) {
	ok, err := h.store.Exists([]byte(key))
	if err != nil || !ok {
		return nil, false, err
	}
	v, err := h.store.Get([]byte(key))
	return v, err == nil, err
}

func (h homeGroupKV) ListAll(context.Context, string) ([]string, error) {
	return nil, errors.New("the home group holds only the log fence marker")
}

func (h homeGroupKV) Delete(_ context.Context, key string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.store.Delete([]byte(key))
}

func (h homeGroupKV) Put(_ context.Context, key string, value []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.store.Set([]byte(key), value)
}

func (h homeGroupKV) Get(_ context.Context, key string) ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	v, ok, err := h.get(key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

func (h homeGroupKV) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok, err := h.get(key); err != nil || ok {
		return false, err
	}
	return true, h.store.Set([]byte(key), value)
}

func (h homeGroupKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	v, ok, err := h.get(key)
	if err != nil || !ok || string(v) != string(expected) {
		return false, err
	}
	return true, h.store.Set([]byte(key), next)
}

func (h homeGroupKV) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	v, ok, err := h.get(key)
	if err != nil || !ok || string(v) != string(expected) {
		return false, err
	}
	return true, h.store.Delete([]byte(key))
}

// TestLogService_ObjstoreDatabaseOfABarrierTenantIsLogFencedInItsHomeGroup:
// a barrier tenant's `backend: objstore` database has its data fence in the
// system store, but the log service routes its logs to the tenant's home
// group like any other database, so StoreResolver.LogFenceTarget answers the
// home group for it. With the real KeyspaceReclaimService as both the
// database manager's reclaimer and the log fence initializer, the home-group
// marker carries the live incarnation (a log write is accepted), and the drop
// tombstones it, so a write admitted before the drop is refused.
func TestLogService_ObjstoreDatabaseOfABarrierTenantIsLogFencedInItsHomeGroup(t *testing.T) {
	home := newFenceGroup(t)
	system := newMemoryKVSvc()
	reclaim := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	// FenceTarget: the system store (an objstore database's data fence);
	// LogFenceTarget: the home group its logs are proposed to.
	reclaim.SetStoreResolver(&fixedStoreResolver{logKV: homeGroupKV{mu: &home.mu, store: home.store}})
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(reclaim))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ls := svc.(*logService)
	ls.SetLogFenceInitializer(reclaim)
	mgr.SetLogReclaimer(ls)
	ctx := acmeCtx()

	live := createAcmeLedger(t, mgr)
	if got := home.marker(t, "acme", "ledger"); string(got) != live {
		t.Fatalf("home group log marker = %q, want the live incarnation %q", got, live)
	}
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"})
	if err != nil {
		t.Fatalf("CreateLog in the live database: %v", err)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("e")}}); err != nil {
		t.Fatalf("Append at the live incarnation: %v", err)
	}
	old, err := ls.admit(ctx, created.ID, nil)
	if err != nil {
		t.Fatalf("admit under the live incarnation: %v", err)
	}

	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	if got := home.marker(t, "acme", "ledger"); !strings.HasPrefix(string(got), string(dropFenceTombstone)) {
		t.Fatalf("home group log marker after the drop = %q, want the drop tombstone", got)
	}
	res, err := old.proposeCmd(ctx, []byte{protocol.OpVerifiableLog})
	if err == nil {
		err = checkResultError(res)
	}
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) || dropping.Name != "ledger" || dropping.TenantID != "acme" {
		t.Fatalf("log write admitted before the drop = %v, want DroppingError for acme/ledger", err)
	}
}

// The route remembers each incarnation whose log marker it has initialised,
// so the initializer is asked once per incarnation. A drop of the database's
// logs ends that incarnation: its entry leaves the route with it, so the
// route holds no entry per incarnation ever created under the name.
func TestLogService_DropForgetsTheLogFenceIncarnation(t *testing.T) {
	home := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &home.mu, store: home.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ls := svc.(*logService)
	ls.SetLogFenceInitializer(&storeLogFenceInit{mu: &home.mu, store: home.store})
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	held := func() int { return len(routeFences(ls, "acme")) }
	if n := held(); n != 1 {
		t.Fatalf("route holds %d fence entries after the first log write, want 1", n)
	}
	if err := ls.DropDatabaseLogs(context.Background(), "acme", "ledger", first); err != nil {
		t.Fatalf("DropDatabaseLogs: %v", err)
	}
	if n := held(); n != 0 {
		t.Fatalf("route holds %d fence entries after the drop, want none", n)
	}
}

// routeFences returns the route's fence entries of tenantID, by name.
func routeFences(ls *logService, tenantID string) map[string]string {
	ls.route.initedMu.Lock()
	defer ls.route.initedMu.Unlock()
	out := map[string]string{}
	for key, incarnation := range ls.route.inited {
		if key.tenant == tenantID {
			out[key.name] = incarnation
		}
	}
	return out
}

// A database dropped and created again without this log service hearing of
// it (a drop through another node) leaves one fence entry per name: the
// successor's write replaces the predecessor's entry, and a write admitted
// while no database holds the name removes it.
func TestLogService_DropElsewhereKeepsOneFenceEntryPerName(t *testing.T) {
	home := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &home.mu, store: home.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ls := svc.(*logService)
	ls.SetLogFenceInitializer(&storeLogFenceInit{mu: &home.mu, store: home.store})
	ctx := acmeCtx()
	for i := 0; i < 3; i++ {
		live := createAcmeLedger(t, mgr)
		ref := LogRef{Database: "ledger", Log: fmt.Sprintf("events-%d", i)}
		if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/acme/" + ref.Log}); err != nil {
			t.Fatalf("CreateLog in incarnation %d: %v", i, err)
		}
		if got := routeFences(ls, "acme"); len(got) != 1 || got["ledger"] != live {
			t.Fatalf("route fence entries after incarnation %d's write = %v, want only ledger at %q", i, got, live)
		}
		if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
			t.Fatalf("DropForTenant in incarnation %d: %v", i, err)
		}
	}
	_, _ = svc.CreateLog(ctx, &CreateLogRequest{LogRef: LogRef{Database: "ledger", Log: "after"}, Origin: "example.test/acme/after"})
	if got := routeFences(ls, "acme"); len(got) != 0 {
		t.Fatalf("route fence entries after a write to a dropped name = %v, want none", got)
	}
}

// The route's fence entries are bounded: a new name at the bound empties
// them before it is recorded.
func TestLogService_FenceEntriesAreBounded(t *testing.T) {
	home := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &home.mu, store: home.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: home.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: mgr,
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ls := svc.(*logService)
	ls.SetLogFenceInitializer(&storeLogFenceInit{mu: &home.mu, store: home.store})
	ls.route.inited = make(map[dbStoreKey]string, maxInitedFences)
	for i := 0; i < maxInitedFences; i++ {
		ls.route.inited[dbStoreKey{tenant: "other", name: fmt.Sprintf("db-%d", i)}] = "inc"
	}
	live := createAcmeLedger(t, mgr)
	if _, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if n := len(ls.route.inited); n != 1 || ls.route.inited[dbStoreKey{tenant: "acme", name: "ledger"}] != live {
		t.Fatalf("route holds %d fence entries after a new name at the bound, want only acme/ledger", n)
	}
}

// secondLookupFails answers the first GetOwned from the registry and
// every later one with err: a registry that fails between two lookups of
// one admission.
type secondLookupFails struct {
	inner LogDatabaseLookup
	err   error
	mu    sync.Mutex
	calls int
}

func (l *secondLookupFails) GetOwned(name, tenantID string) (*database.Database, error) {
	l.mu.Lock()
	l.calls++
	n := l.calls
	l.mu.Unlock()
	if n > 1 {
		return nil, l.err
	}
	return l.inner.GetOwned(name, tenantID)
}

// TestLogService_AdmitFencesToItsOneDatabaseLookup proves a write is
// fenced to the incarnation of the one lookup that resolved its target:
// a registry that fails afterwards cannot leave it unfenced (Codex round
// 1 P1 at 9428bf8de4), so the drop that follows refuses it.
func TestLogService_AdmitFencesToItsOneDatabaseLookup(t *testing.T) {
	g := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	first := createAcmeLedger(t, mgr)
	unavailable := errors.New("database registry unavailable")
	svc, err := NewLogService(LogServiceConfig{
		Resolver:  &fixedShardResolver{host: &gatedHost{mockHost: g.host(t), enabled: map[uint64]bool{1: true}}, shardID: 1},
		Databases: &secondLookupFails{inner: mgr, err: unavailable},
		Signers:   newPausingSigners(),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ctx := acmeCtx()
	id := vlog.LogID{TenantID: "acme", Database: "ledger", Log: "events"}
	h, err := svc.(*logService).admit(ctx, id, nil)
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if h.incarnation != first || h.fence.guard == nil {
		t.Fatalf("admitted incarnation %q, guard %v; want fenced to %q by the one lookup", h.incarnation, h.fence.guard, first)
	}
	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	res, err := h.proposeCmd(ctx, []byte{protocol.OpVerifiableLog})
	if err == nil {
		err = checkResultError(res)
	}
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) || dropping.Name != "ledger" || dropping.TenantID != "acme" {
		t.Fatalf("write admitted before the drop = %v, want DroppingError for acme/ledger", err)
	}
}

// TestLogService_ReadRefusesAnEarlierIncarnationsLog proves a log an
// earlier database of the name left behind -- here because the drop ran
// with no log reclaimer -- is not served to the database created again
// under it: a read naming it is answered LogNotFoundError and a list
// leaves it out.
func TestLogService_ReadRefusesAnEarlierIncarnationsLog(t *testing.T) {
	g := newFenceGroup(t)
	svc, mgr := newFencedLogService(t, g, nil)
	ctx := acmeCtx()
	first := createAcmeLedger(t, mgr)
	if _, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events"}); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte("one")}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: testLogRef}); err != nil {
		t.Fatalf("Head under the live incarnation: %v", err)
	}
	mgr.SetLogReclaimer(nil)
	if err := mgr.DropForTenant(ctx, "ledger"); err != nil {
		t.Fatalf("drop acme/ledger: %v", err)
	}
	if second := createAcmeLedger(t, mgr); second == first {
		t.Fatalf("recreated acme/ledger kept incarnation %q", first)
	}

	var notFound *vlog.LogNotFoundError
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: testLogRef}); !errors.As(err, &notFound) {
		t.Fatalf("Head of the earlier incarnation's log = %v, want LogNotFoundError", err)
	}
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: testLogRef, Limit: 10}); !errors.As(err, &notFound) {
		t.Fatalf("GetEntries of the earlier incarnation's log = %v, want LogNotFoundError", err)
	}
	listed, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "ledger"})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs in the successor = %v, %v; want the earlier log left out", listed, err)
	}
}

// TestLogService_IncarnationWritesWaitForDropFeature proves a group on which
// featuregate.VerifiableLogDrop is not yet active -- a replica there would
// decode a create's descriptor without the incarnation and persist other
// bytes than its peers -- records no incarnation on a create, and serves the
// resulting legacy log to the database that holds its name (read, list,
// append, rotate), while a key rotation of a log that records one is refused
// with *LogFeatureNotActiveError until every replica carries it.
func TestLogService_IncarnationWritesWaitForDropFeature(t *testing.T) {
	g := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	newSvc := func(host Host) LogService {
		svc, err := NewLogService(LogServiceConfig{
			Resolver:  &fixedShardResolver{host: host, shardID: 1},
			Databases: mgr,
			Signers:   newHSMProvider(),
		})
		if err != nil {
			t.Fatalf("NewLogService: %v", err)
		}
		return svc
	}
	mixed := newSvc(&featureHost{mockHost: g.host(t), active: map[feature.Feature]bool{featuregate.VerifiableLog: true, featuregate.VerifiableLogKeys: true}})
	upgraded := newSvc(&gatedHost{mockHost: g.host(t), enabled: map[uint64]bool{1: true}})
	ctx := acmeCtx()
	live := createAcmeLedger(t, mgr)
	readDesc := func(id vlog.LogID) *vlog.Descriptor {
		t.Helper()
		g.mu.Lock()
		defer g.mu.Unlock()
		desc, err := vlog.ReadDescriptor(g.store, id)
		if err != nil {
			t.Fatalf("descriptor %v: %v", id, err)
		}
		return desc
	}

	created, err := mixed.CreateLog(ctx, &CreateLogRequest{LogRef: testLogRef, Origin: "example.test/acme/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog before the drop feature: %v", err)
	}
	if desc := readDesc(created.ID); desc.Incarnation != "" {
		t.Fatalf("create before the drop feature recorded incarnation %q; want none", desc.Incarnation)
	}
	for name, svc := range map[string]LogService{"mixed": mixed, "upgraded": upgraded} {
		if _, err := svc.Append(ctx, &AppendRequest{LogRef: testLogRef, Entries: [][]byte{[]byte(name)}}); err != nil {
			t.Fatalf("%s: Append to the legacy log: %v", name, err)
		}
		if _, err := svc.Head(ctx, &HeadRequest{LogRef: testLogRef}); err != nil {
			t.Fatalf("%s: Head of the legacy log in incarnation %q: %v", name, live, err)
		}
		listed, err := svc.ListLogs(ctx, &ListLogsRequest{Database: "ledger"})
		if err != nil || len(listed.Logs) != 1 {
			t.Fatalf("%s: ListLogs = %v, %v; want the legacy log", name, listed, err)
		}
		if _, err := svc.RotateKey(ctx, &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519}); err != nil {
			t.Fatalf("%s: RotateKey of the legacy log: %v", name, err)
		}
	}
	if desc := readDesc(created.ID); desc.Incarnation != "" || len(desc.Keys) != 3 {
		t.Fatalf("legacy log after two rotations = %+v; want no incarnation and three keys", desc)
	}

	stamped := LogRef{Database: "ledger", Log: "stamped"}
	made, err := upgraded.CreateLog(ctx, &CreateLogRequest{LogRef: stamped, Origin: "example.test/acme/stamped", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog with the drop feature: %v", err)
	}
	if desc := readDesc(made.ID); desc.Incarnation != live {
		t.Fatalf("create with the drop feature recorded %q; want %q", desc.Incarnation, live)
	}
	var inactive *LogFeatureNotActiveError
	if _, err := mixed.RotateKey(ctx, &RotateKeyRequest{LogRef: stamped, SigningKeyType: vlog.SignatureEd25519}); !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogDrop {
		t.Fatalf("RotateKey of a log recording an incarnation before the drop feature = %v; want LogFeatureNotActiveError for %s", err, featuregate.VerifiableLogDrop)
	}
	if desc := readDesc(made.ID); len(desc.Keys) != 1 {
		t.Fatalf("refused rotation left %d keys; want 1", len(desc.Keys))
	}
}

// TestLogService_StandaloneBarrierStoreFencesAPausedCreate proves the
// standalone barrier store, which has no group to carry the drop-fence
// guard, refuses a create paused in the signer across its database's drop
// and recreation: the incarnation is checked under the lock the drop's
// reclamation also takes.
func TestLogService_StandaloneBarrierStoreFencesAPausedCreate(t *testing.T) {
	signers := newPausingSigners()
	f := newStandaloneBarrierFixtureWithSigners(t, signers)
	g := newFenceGroup(t)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
	t.Cleanup(func() { _ = mgr.Close() })
	f.route.databases = mgr
	mgr.SetLogReclaimer(f.svc.(*logService))
	create := func() string {
		db, err := mgr.Create(database.DatabaseConfig{TenantID: "vault", Name: "ledger", Backend: database.BackendMemory})
		if err != nil {
			t.Fatalf("create vault/ledger: %v", err)
		}
		return db.Incarnation()
	}
	first := create()
	ref := LogRef{Database: "ledger", Log: "paused"}

	done := make(chan error, 1)
	go func() {
		_, err := f.svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/vault/paused", SigningKeyType: vlog.SignatureEd25519})
		done <- err
	}()
	<-signers.entered
	if err := mgr.DropForTenant(f.ctx, "ledger"); err != nil {
		t.Fatalf("drop vault/ledger: %v", err)
	}
	if second := create(); second == first {
		t.Fatalf("recreated vault/ledger kept incarnation %q", first)
	}
	close(signers.release)

	var dropping *database.DroppingError
	if err := <-done; !errors.As(err, &dropping) || dropping.Name != "ledger" {
		t.Fatalf("paused CreateLog = %v, want DroppingError for vault/ledger", err)
	}
	var notFound *vlog.LogNotFoundError
	if _, err := f.svc.Head(f.ctx, &HeadRequest{LogRef: ref}); !errors.As(err, &notFound) {
		t.Fatalf("Head in the successor = %v, want LogNotFoundError", err)
	}
	listed, err := f.svc.ListLogs(f.ctx, &ListLogsRequest{Database: "ledger"})
	if err != nil || len(listed.Logs) != 0 {
		t.Fatalf("ListLogs in the successor = %v, %v; want no log", listed, err)
	}
}

// transferLogViews serves the fake data-plane views with a real log
// service, as the server's registry does.
type transferLogViews struct {
	*fakeDatabaseViews
	logs LogService
}

func (v transferLogViews) LogService(string, string) (LogService, error) { return v.logs, nil }

// TestTenantTransferStore_LogProbeAsSystemOperator: the export's log probe
// reads the exported tenant's logs on the node's behalf. An authenticated
// system-tenant backup operator, whom ListLogs confines to its own tenant,
// exports a tenant's database that holds no logs, and is refused one that
// holds a user log.
func TestTenantTransferStore_LogProbeAsSystemOperator(t *testing.T) {
	operator := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "backup-operator", TenantID: tenantid.System})
	for _, tc := range []struct {
		name    string
		logs    []vlog.LogID
		refused bool
	}{
		{name: "no logs"},
		{name: "a user log", logs: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: "events"}}, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var asked vlog.ListRequest
			logs := newTestLogService(t, readHost(func(q interface{}) (interface{}, error) {
				asked, _ = q.(vlog.ListRequest)
				return tc.logs, nil
			}), nil)
			mgr := newTransferManager(t)
			seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"o/1": "widget"})
			store := NewTenantTransferStore(mgr, newFakeTransferTenants())
			store.SetDatabaseViews(transferLogViews{fakeDatabaseViews: newFakeDatabaseViews(), logs: logs})
			_, err := store.SnapshotTenantDatabase(operator, "acme", "orders")
			var engine *TenantDatabaseEngineContentError
			switch {
			case tc.refused && !errors.As(err, &engine):
				t.Fatalf("SnapshotTenantDatabase = %v, want *TenantDatabaseEngineContentError", err)
			case !tc.refused && err != nil:
				t.Fatalf("SnapshotTenantDatabase by the system operator = %v", err)
			}
			if asked != (vlog.ListRequest{TenantID: "acme", Database: "orders"}) {
				t.Fatalf("log probe read %+v, want acme's orders", asked)
			}
		})
	}
}
