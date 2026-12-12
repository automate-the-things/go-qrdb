package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// standaloneNode is a LocalHomes node double: a system store and one store
// per tenant, every write taken under a node-wide RW fence.
type standaloneNode struct {
	fence   sync.RWMutex
	mu      sync.Mutex
	system  storage.Storage
	tenants map[string]storage.Storage
	audit   string
}

func newStandaloneNode(t *testing.T, tenants ...string) *standaloneNode {
	t.Helper()
	n := &standaloneNode{system: memory.NewStorage(), tenants: map[string]storage.Storage{}, audit: filepath.Join(t.TempDir(), "audit.trail")}
	for _, id := range tenants {
		n.tenants[id] = memory.NewStorage()
	}
	return n
}

// dbPrefix places a database's keys under two prefixes, its records and its
// index entries, as the system store does.
func dbPrefix(db string) [][]byte { return [][]byte{[]byte(db + "/"), []byte("idx/" + db + "/")} }

func (n *standaloneNode) sources(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, u := range create {
		if u.Kind == BackupUnitTenant && n.tenants[u.TenantID] == nil {
			n.tenants[u.TenantID] = memory.NewStorage()
		}
	}
	out := []StandaloneUnitSource{{Unit: BackupUnit{Kind: BackupUnitSystem, Databases: []string{"default", "second"}}, Store: n.system, DatabasePrefix: dbPrefix}}
	ids := make([]string, 0, len(n.tenants))
	for id := range n.tenants {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		out = append(out, StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id, Databases: []string{"default"}}, Store: n.tenants[id], DatabasePrefix: dbPrefix})
	}
	return out, nil
}

func (n *standaloneNode) provider() *LocalUnitProvider {
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		n.fence.Lock()
		return n.fence.Unlock, nil
	})
	return NewLocalUnitProvider(fence, n.sources, n.audit)
}

// put writes one record to every named store under the fence's read side,
// as one node-wide write.
func (n *standaloneNode) put(t *testing.T, key, val string, stores ...storage.Storage) {
	t.Helper()
	n.fence.RLock()
	defer n.fence.RUnlock()
	for _, s := range stores {
		if err := s.Set([]byte(key), []byte(val)); err != nil {
			t.Errorf("Set: %v", err)
		}
	}
}

func dumpStore(t *testing.T, s storage.Storage) map[string]string {
	t.Helper()
	out := map[string]string{}
	it := s.NewIterator(&storage.IteratorOptions{})
	defer it.Close()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		out[string(it.Key())] = string(it.Value())
	}
	return out
}

// mapSink is a BackupSink double shared by two services, so a backup taken
// on one node can be restored on another.
type mapSink struct {
	mu     sync.Mutex
	infos  map[string]BackupInfo
	shards map[string]map[uint64][]byte
	envs   map[string]*BackupEnvelope
}

func newMapSink() *mapSink {
	return &mapSink{infos: map[string]BackupInfo{}, shards: map[string]map[uint64][]byte{}, envs: map[string]*BackupEnvelope{}}
}

func (m *mapSink) Write(_ context.Context, info BackupInfo, shards map[uint64][]byte, env *BackupEnvelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.infos[info.ID], m.shards[info.ID], m.envs[info.ID] = info, shards, env
	return nil
}

func (m *mapSink) ReadInfo(_ context.Context, id string) (*BackupInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	info, ok := m.infos[id]
	if !ok {
		return nil, &BackupNotFoundError{ID: id}
	}
	return &info, nil
}

func (m *mapSink) ReadShards(_ context.Context, id string) (map[uint64][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shards[id], nil
}

func (m *mapSink) ReadEnvelope(_ context.Context, id string) (*BackupEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.envs[id], nil
}

func (m *mapSink) List(context.Context) ([]BackupInfo, error) { return nil, nil }
func (m *mapSink) Delete(context.Context, string) error       { return nil }

// oneShardProvider is a raft ShardSnapshotProvider double with one shard.
type oneShardProvider struct{ data []byte }

func (p *oneShardProvider) AvailableShards(context.Context) ([]uint64, error) {
	return []uint64{1}, nil
}
func (p *oneShardProvider) SnapshotShard(context.Context, uint64) ([]byte, error) {
	return p.data, nil
}
func (p *oneShardProvider) RestoreShard(_ context.Context, _ uint64, data []byte) error {
	p.data = data
	return nil
}

func standaloneOpts(t *testing.T) BackupOptions {
	return BackupOptions{Destination: "local", KeyRef: writeTestKeyFile(t, 41)}
}

func newStandaloneService(t *testing.T, n *standaloneNode, sink BackupSink) *BackupService {
	t.Helper()
	opts := []BackupServiceOption{WithStandaloneUnits(n.provider())}
	if sink != nil {
		opts = append(opts, WithBackupSink(sink))
	}
	return mustNewBackupService(t, nil, opts...).(*BackupService)
}

func TestStandaloneBackup_ConsistentPointUnderWriters(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	svc := newStandaloneService(t, src, nil)
	stores := []storage.Storage{src.system, src.tenants["acme"], src.tenants["globex"]}

	stop := make(chan struct{})
	started := make(chan struct{})
	done := make(chan int)
	go func() {
		i := 0
		for ; ; i++ {
			select {
			case <-stop:
				done <- i
				return
			default:
			}
			src.put(t, fmt.Sprintf("default/k%06d", i), fmt.Sprintf("v%d", i), stores...)
			if i == 50 {
				close(started)
			}
		}
	}()
	<-started
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	close(stop)
	written := <-done
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	dsvc := newStandaloneService(t, dst, nil)
	dsvc.backups = svc.backups
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, ValidateFirst: true}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	sys := dumpStore(t, dst.system)
	if len(sys) > written {
		t.Fatalf("restored %d records, more than the %d ever written", len(sys), written)
	}
	for _, id := range []string{"acme", "globex"} {
		got := dumpStore(t, dst.tenants[id])
		if len(got) != len(sys) {
			t.Fatalf("tenant %s holds %d records, system %d: not one consistent point", id, len(got), len(sys))
		}
	}
	for i := 0; i < len(sys); i++ {
		k := fmt.Sprintf("default/k%06d", i)
		if sys[k] != fmt.Sprintf("v%d", i) {
			t.Fatalf("restored system is not an acknowledged prefix at %s", k)
		}
	}
	if len(sys) < 51 {
		t.Fatalf("restored %d records, want at least the 51 acknowledged before the backup", len(sys))
	}
}

func TestStandaloneBackup_TenantDEKIsolation(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a", "secret-a", src.tenants["acme"])
	src.put(t, "default/b", "secret-b", src.tenants["globex"])
	svc := newStandaloneService(t, src, nil)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	entry, err := svc.loadEntry(ctx, info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	var a, b backupManifestUnit
	for _, mu := range manifest.Units {
		switch mu.TenantID {
		case "acme":
			a = mu
		case "globex":
			b = mu
		}
	}
	if bytes.Equal(a.WrappedDEK, b.WrappedDEK) || len(a.WrappedDEK) == 0 {
		t.Fatal("tenant units must carry distinct wrapped DEKs")
	}
	aEntry := *entry
	env := *entry.envelope
	env.WrappedDEK = a.WrappedDEK
	aEntry.envelope = &env
	aGCM, err := svc.resolveDEK(ctx, &aEntry, "")
	if err != nil {
		t.Fatalf("unwrap tenant A DEK: %v", err)
	}
	aad := buildShardAAD(info.ID, info.Destination, b.Artifact, envelopeFormatVersion)
	if _, err := decryptShard(aGCM, aad, entry.shards[b.Artifact]); err == nil {
		t.Fatal("tenant B's unit opened under tenant A's DEK")
	}
	aad = buildShardAAD(info.ID, info.Destination, a.Artifact, envelopeFormatVersion)
	if _, err := decryptShard(aGCM, aad, entry.shards[a.Artifact]); err != nil {
		t.Fatalf("tenant A's unit does not open under its own DEK: %v", err)
	}
}

func TestStandaloneBackup_TamperedUnitRefusedBeforeImport(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	last := uint64(len(sink.shards[info.ID]) - 1)
	sink.shards[info.ID][last][0] ^= 0xff

	dst := newStandaloneNode(t)
	_, err = newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var vf *BackupVerificationFailedError
	if !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup = %v, want *BackupVerificationFailedError", err)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("a unit was imported before every unit verified")
	}

	sink.envs[info.ID].SealedManifest[0] ^= 0xff
	if _, err := newStandaloneService(t, newStandaloneNode(t), sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err == nil {
		t.Fatal("a tampered manifest was accepted")
	}
}

// TestStandaloneBackup_VerifyAuthenticatesManifest: the stored checksum
// covers only the unit artifacts, so VerifyBackup on a standalone node
// must also open the sealed manifest under the wrapped DEK and check
// every unit digest; a backup whose wrapped key or manifest alone is
// corrupted is not valid.
func TestStandaloneBackup_VerifyAuthenticatesManifest(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if vr, err := svc.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Fatalf("intact VerifyBackup = %+v, %v; want valid", vr, err)
	}

	env := sink.envs[info.ID]
	for name, field := range map[string][]byte{"wrapped DEK": env.WrappedDEK, "sealed manifest": env.SealedManifest} {
		field[len(field)/2] ^= 0xff
		vr, err := svc.VerifyBackup(ctx, info.ID)
		if err != nil {
			t.Fatalf("%s: VerifyBackup: %v", name, err)
		}
		if vr.Valid || len(vr.Errors) == 0 {
			t.Fatalf("%s corrupted: VerifyBackup = %+v, want invalid with a reason", name, vr)
		}
		if !vr.ChecksumMatch {
			t.Fatalf("%s corrupted: the artifact checksum should still match", name)
		}
		field[len(field)/2] ^= 0xff
	}
	if vr, err := svc.VerifyBackup(ctx, info.ID); err != nil || !vr.Valid {
		t.Fatalf("restored VerifyBackup = %+v, %v; want valid", vr, err)
	}
}

func TestStandaloneBackup_RunModeMismatchBothWays(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	node := newStandaloneNode(t)
	node.put(t, "default/x", "1", node.system)
	standalone := newStandaloneService(t, node, sink)
	raft := mustNewBackupService(t, &oneShardProvider{data: []byte("shard")}, WithBackupSink(sink))

	sInfo, err := standalone.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("standalone CreateBackup: %v", err)
	}
	rInfo, err := raft.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("raft CreateBackup: %v", err)
	}

	var mm *BackupRunModeMismatchError
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: sInfo.ID}); !errors.As(err, &mm) || mm.BackupMode != BackupRunModeStandalone {
		t.Fatalf("raft restore of a standalone backup = %v, want mismatch", err)
	}
	// The offline Raft boot restore reads shards through DecryptBackupShard:
	// a standalone backup refuses there too, before any shard is returned.
	for _, shardID := range []uint64{0, 1} {
		if data, err := raft.(*BackupService).DecryptBackupShard(ctx, sInfo.ID, shardID, "", false); !errors.As(err, &mm) || mm.BackupMode != BackupRunModeStandalone || data != nil {
			t.Fatalf("offline raft decrypt of a standalone backup shard %d = %d bytes, %v; want mismatch", shardID, len(data), err)
		}
	}
	if data, err := raft.(*BackupService).DecryptBackupShard(ctx, rInfo.ID, 1, "", false); err != nil || len(data) == 0 {
		t.Fatalf("offline raft decrypt of a raft backup = %d bytes, %v; want the shard", len(data), err)
	}
	if _, err := standalone.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID}); !errors.As(err, &mm) || mm.BackupMode != BackupRunModeRaft {
		t.Fatalf("standalone restore of a raft backup = %v, want mismatch", err)
	}
}

func TestStandaloneBackup_Refusals(t *testing.T) {
	ctx := context.Background()
	node := newStandaloneNode(t, "acme")
	svc := newStandaloneService(t, node, nil)
	var encReq *BackupEncryptionRequiredError
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone}); !errors.As(err, &encReq) {
		t.Fatalf("Encryption none = %v, want *BackupEncryptionRequiredError", err)
	}
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local"}); !errors.As(err, &encReq) {
		t.Fatalf("no key = %v, want *BackupEncryptionRequiredError", err)
	}
	var addr *BackupAddressingModeError
	opts := standaloneOpts(t)
	opts.ShardIDs = []uint64{1}
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &addr) || addr.Mode != BackupRunModeStandalone {
		t.Fatalf("ShardIDs on standalone = %v, want addressing error", err)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: "x", TargetShards: []uint64{1}}); !errors.As(err, &addr) {
		t.Fatalf("TargetShards on standalone = %v, want addressing error", err)
	}
	var nf *BackupUnitNotFoundError
	opts = standaloneOpts(t)
	opts.Tenants = []string{"nobody"}
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &nf) {
		t.Fatalf("unknown tenant = %v, want *BackupUnitNotFoundError", err)
	}

	raft := mustNewBackupService(t, &oneShardProvider{data: []byte("s")})
	opts = standaloneOpts(t)
	opts.Tenants = []string{"acme"}
	if _, err := raft.CreateBackup(ctx, opts); !errors.As(err, &addr) || addr.Mode != BackupRunModeRaft {
		t.Fatalf("Tenants on raft = %v, want addressing error", err)
	}
	if _, err := raft.RestoreBackup(ctx, RestoreOptions{BackupID: "x", Databases: []string{"d"}}); !errors.As(err, &addr) {
		t.Fatalf("Databases on raft = %v, want addressing error", err)
	}
}

func TestStandaloneBackup_FullAndSelectiveRestore(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "second/s2", "sys2", src.system)
	src.put(t, "idx/second/i2", "sys2-index", src.system)
	// A key outside every database: a full backup and restore carry the
	// whole unit, not only its databases' prefixes.
	src.put(t, "catalog/users/u1", "user", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	trail := []byte("record-1\nrecord-2\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	// Records after the fence point are not in the backup.
	if err := os.WriteFile(src.audit, append(trail, "late\n"...), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	full := newStandaloneNode(t)
	fsvc := newStandaloneService(t, full, sink)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	assertSameStore(t, "system", src.system, full.system)
	for _, id := range []string{"acme", "globex"} {
		assertSameStore(t, id, src.tenants[id], full.tenants[id])
	}
	got, err := os.ReadFile(full.audit)
	if err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want the captured prefix %q", got, err, trail)
	}

	var notEmpty *RestoreTargetNotEmptyError
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &notEmpty) {
		t.Fatalf("restore onto a non-empty unit = %v, want *RestoreTargetNotEmptyError", err)
	}

	sel := newStandaloneNode(t)
	if _, err := newStandaloneService(t, sel, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("selective RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], sel.tenants["acme"])
	if _, ok := sel.tenants["globex"]; ok || len(dumpStore(t, sel.system)) != 0 {
		t.Fatal("a selective restore of one tenant imported another unit")
	}
	if _, err := os.Stat(sel.audit); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a selective restore wrote the audit trail")
	}

	db := newStandaloneNode(t)
	if _, err := newStandaloneService(t, db, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Databases: []string{"second"}}); err != nil {
		t.Fatalf("database RestoreBackup: %v", err)
	}
	if got := dumpStore(t, db.system); len(got) != 2 || got["second/s2"] != "sys2" || got["idx/second/i2"] != "sys2-index" {
		t.Fatalf("database restore = %v, want only second/s2 and idx/second/i2", got)
	}
}

// TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence creates a tenant
// after the backup lists the node's units but before its fence: the whole
// node backup holds the units at the cut, so a full restore brings the
// tenant back, its data and its databases.
func TestStandaloneBackup_FullBackupHoldsTheUnitsAtTheFence(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	created := false
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		if !created {
			created = true
			late := memory.NewStorage()
			src.put(t, "default/l1", "late", late)
			src.mu.Lock()
			src.tenants["late"] = late
			src.mu.Unlock()
		}
		src.fence.Lock()
		return src.fence.Unlock, nil
	})
	sink := newMapSink()
	svc := mustNewBackupService(t, nil,
		WithStandaloneUnits(NewLocalUnitProvider(fence, src.sources, src.audit)),
		WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	full := newStandaloneNode(t)
	fsvc := newStandaloneService(t, full, sink)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	if full.tenants["late"] == nil {
		t.Fatal("the tenant created before the fence is not in the full backup")
	}
	for _, id := range []string{"acme", "late"} {
		assertSameStore(t, id, src.tenants[id], full.tenants[id])
	}
	assertSameStore(t, "system", src.system, full.system)

	sel := newStandaloneNode(t)
	if _, err := newStandaloneService(t, sel, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"late"}, Databases: []string{"default"}}); err != nil {
		t.Fatalf("database RestoreBackup of the late tenant: %v", err)
	}
	assertSameStore(t, "late", src.tenants["late"], sel.tenants["late"])
}

// TestStandaloneBackup_RestoreByPart: a boot restore imports the audit
// trail, the system unit and the tenant units at three points of the boot;
// each part imports only itself, and together they equal a full restore.
func TestStandaloneBackup_RestoreByPart(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	trail := []byte("record-1\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	svc := newStandaloneService(t, dst, sink)
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartAudit}); err != nil {
		t.Fatalf("audit part: %v", err)
	}
	if got, err := os.ReadFile(dst.audit); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want %q", got, err, trail)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("the audit part imported a unit")
	}
	// The node writes its own boot records after the restored prefix; the
	// unit parts no longer look at the trail.
	if err := os.WriteFile(dst.audit, append(trail, "boot\n"...), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartSystem}); err != nil {
		t.Fatalf("system part: %v", err)
	}
	assertSameStore(t, "system", src.system, dst.system)
	if len(dst.tenants) != 0 {
		t.Fatal("the system part imported a tenant unit")
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartTenants}); err != nil {
		t.Fatalf("tenant part: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], dst.tenants["acme"])

	var notEmpty *RestoreTargetNotEmptyError
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: RestorePartAudit}); !errors.As(err, &notEmpty) {
		t.Fatalf("audit part onto a written trail = %v; want *RestoreTargetNotEmptyError", err)
	}
}

// TestStandaloneBackup_FullRestoreChecksEveryUnitFirst: a full restore onto
// a node where only a later unit holds data is refused before the first
// import, so neither the audit trail nor the earlier units are written.
func TestStandaloneBackup_FullRestoreChecksEveryUnitFirst(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	if err := os.WriteFile(src.audit, []byte("record-1\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t, "globex")
	dst.put(t, "default/g0", "already", dst.tenants["globex"])
	_, err = newStandaloneService(t, dst, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var notEmpty *RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) || notEmpty.Unit != (BackupUnit{Kind: BackupUnitTenant, TenantID: "globex"}).Name() {
		t.Fatalf("full restore onto a node with a non-empty globex = %v, want *RestoreTargetNotEmptyError for globex", err)
	}
	if got := dumpStore(t, dst.system); len(got) != 0 {
		t.Fatalf("system unit = %v after a refused restore, want empty", got)
	}
	if _, ok := dst.tenants["acme"]; ok {
		t.Fatal("a refused restore created tenant acme")
	}
	if _, err := os.Stat(dst.audit); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a refused restore wrote the audit trail")
	}
}

// memShardUnit is a shard-backed unit: its snapshot stream is the shard's
// whole content, as a tenant host's export is.
type memShardUnit struct {
	data      []byte
	importErr error
	// kv is the shard's keyspace as its database-scoped reads and writes
	// see it.
	kv map[string]string
	// onImport, when set, runs after ImportSnapshot stored the data.
	onImport func()
}

func (m *memShardUnit) ReadPrefixes(_ context.Context, prefixes [][]byte) ([]ShardKeyValue, error) {
	var out []ShardKeyValue
	for k, v := range m.kv {
		for _, p := range prefixes {
			if bytes.HasPrefix([]byte(k), p) {
				out = append(out, ShardKeyValue{Key: []byte(k), Value: []byte(v)})
				break
			}
		}
	}
	return out, nil
}

func (m *memShardUnit) WriteKeys(_ context.Context, kvs []ShardKeyValue) error {
	if m.importErr != nil {
		return m.importErr
	}
	if m.kv == nil {
		m.kv = map[string]string{}
	}
	for _, kv := range kvs {
		m.kv[string(kv.Key)] = string(kv.Value)
	}
	return nil
}

func (m *memShardUnit) ExportSnapshot(context.Context) ([]byte, error) {
	return append([]byte(nil), m.data...), nil
}

func (m *memShardUnit) ImportSnapshot(_ context.Context, data []byte) error {
	if m.importErr != nil {
		return m.importErr
	}
	m.data = append([]byte(nil), data...)
	if m.onImport != nil {
		m.onImport()
	}
	return nil
}

// TestStandaloneBackup_ShardUnitRoundTrip: a tenant unit held on a tenant
// host's shard is captured through its snapshot export inside the fence,
// restored through its import, refused when the target shard holds data,
// and cannot select databases.
func TestStandaloneBackup_ShardUnitRoundTrip(t *testing.T) {
	ctx := context.Background()
	newProvider := func(shards map[string]*memShardUnit, fenced *bool) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) {
			*fenced = true
			return func() { *fenced = false }, nil
		})
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && shards[u.TenantID] == nil {
					// A fresh tenant host writes its own bootstrap records.
					shards[u.TenantID] = &memShardUnit{data: []byte("bootstrap")}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, sh := range shards {
				out = append(out, StandaloneUnitSource{
					Unit:           BackupUnit{Kind: BackupUnitTenant, TenantID: id, Databases: []string{"default", "other"}},
					Shard:          fenceChecked{sh, fenced, t},
					DatabasePrefix: func(db string) [][]byte { return [][]byte{[]byte(id + "/" + db + "/")} },
					Created:        created[id],
				})
			}
			return out, nil
		}, "")
	}
	var srcFenced, dstFenced bool
	src := map[string]*memShardUnit{"acme": {data: []byte("acme-snapshot"), kv: map[string]string{
		"acme/default/k": "default-value",
		"acme/other/k":   "other-value",
	}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, &srcFenced)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := map[string]*memShardUnit{}
	dsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(dst, &dstFenced)), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := string(dst["acme"].data); got != "acme-snapshot" {
		t.Fatalf("restored shard = %q, want acme-snapshot", got)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &notEmpty) {
		t.Fatalf("restore onto a non-empty shard = %v, want *RestoreTargetNotEmptyError", err)
	}
	var notFound *BackupUnitNotFoundError
	if _, err := newProvider(map[string]*memShardUnit{}, &dstFenced).Capture(ctx, []BackupUnit{{Kind: BackupUnitTenant, TenantID: "nobody"}}); !errors.As(err, &notFound) {
		t.Fatalf("Capture of an unknown unit = %v, want *BackupUnitNotFoundError", err)
	}
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}, Databases: []string{"missing"}}); !errors.As(err, &notFound) {
		t.Fatalf("selection of a database the tenant does not hold = %v, want *BackupUnitNotFoundError", err)
	}

	// A database-selective backup of a shard unit captures only the named
	// database's keys, and restores them onto a fresh tenant without
	// replacing its shard.
	opts := standaloneOpts(t)
	opts.Tenants, opts.Databases = []string{"acme"}, []string{"default"}
	dbInfo, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup(tenant acme, database default): %v", err)
	}
	fresh := map[string]*memShardUnit{}
	fsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(fresh, &dstFenced)), WithBackupSink(sink)).(*BackupService)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: dbInfo.ID, Tenants: []string{"acme"}, Databases: []string{"default"}}); err != nil {
		t.Fatalf("RestoreBackup(tenant acme, database default): %v", err)
	}
	if got := fresh["acme"].kv; len(got) != 1 || got["acme/default/k"] != "default-value" {
		t.Fatalf("restored keys = %v, want only acme/default/k", got)
	}
	if got := string(fresh["acme"].data); got != "bootstrap" {
		t.Fatalf("database restore replaced the shard: %q", got)
	}

	// A database is selected from a whole-tenant backup, and one database
	// from a backup of two: keys of the others are skipped, not refused.
	opts = standaloneOpts(t)
	opts.Tenants, opts.Databases = []string{"acme"}, []string{"default", "other"}
	twoInfo, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup(tenant acme, databases default+other): %v", err)
	}
	for name, id := range map[string]string{"whole": info.ID, "two databases": twoInfo.ID} {
		sel := map[string]*memShardUnit{}
		ssvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(sel, &dstFenced)), WithBackupSink(sink)).(*BackupService)
		if _, err := ssvc.RestoreBackup(ctx, RestoreOptions{BackupID: id, Tenants: []string{"acme"}, Databases: []string{"default"}}); err != nil {
			t.Fatalf("%s: RestoreBackup(tenant acme, database default): %v", name, err)
		}
		if got := sel["acme"].kv; len(got) != 1 || got["acme/default/k"] != "default-value" {
			t.Fatalf("%s: restored keys = %v, want only acme/default/k", name, got)
		}
		if got := string(sel["acme"].data); got != "bootstrap" {
			t.Fatalf("%s: database restore replaced the shard: %q", name, got)
		}
	}
}

// TestStandaloneBackup_ShardUnitEmptyIsExistence: a shard unit's emptiness
// is whether the tenant exists on the target. A tenant that already exists
// is refused even when its shard holds nothing; a tenant the restore creates
// is empty even though its fresh host wrote bootstrap records.
func TestStandaloneBackup_ShardUnitEmptyIsExistence(t *testing.T) {
	ctx := context.Background()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	provider := func(shards map[string]*memShardUnit) *LocalUnitProvider {
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if shards[u.TenantID] == nil {
					shards[u.TenantID] = &memShardUnit{data: []byte("bootstrap")}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, sh := range shards {
				out = append(out, StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Shard: sh, Created: created[id]})
			}
			return out, nil
		}, "")
	}
	acme := []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}}

	existing := provider(map[string]*memShardUnit{"acme": {}})
	var notEmpty *RestoreTargetNotEmptyError
	if err := existing.CheckRestoreTargets(ctx, acme, false); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on an existing tenant with an empty shard = %v, want *RestoreTargetNotEmptyError", err)
	}
	if err := existing.RestoreUnit(ctx, acme[0], encodeUnitParts(nil, []byte("snap"), nil, nil)); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit on an existing tenant = %v, want *RestoreTargetNotEmptyError", err)
	}

	shards := map[string]*memShardUnit{}
	fresh := provider(shards)
	if err := fresh.CheckRestoreTargets(ctx, acme, false); err != nil {
		t.Fatalf("CheckRestoreTargets on an absent tenant: %v", err)
	}
	if err := fresh.RestoreUnit(ctx, acme[0], encodeUnitParts(nil, []byte("snap"), nil, nil)); err != nil {
		t.Fatalf("RestoreUnit creating the tenant: %v", err)
	}
	if got := string(shards["acme"].data); got != "snap" {
		t.Fatalf("restored shard = %q, want snap", got)
	}
}

// TestStandaloneBackup_TwoPartTenantUnit: an isolated tenant is one unit of
// two parts, its home store and its tenant host's shard. Both restore
// together, and when the shard part fails nothing of the tenant the restore
// created is left behind: the home store part is not committed and the
// tenant is discarded.
func TestStandaloneBackup_TwoPartTenantUnit(t *testing.T) {
	ctx := context.Background()
	type tenant struct {
		home  storage.Storage
		shard *memShardUnit
	}
	newProvider := func(tenants map[string]*tenant, importErr error) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
					tenants[u.TenantID] = &tenant{home: memory.NewStorage(), shard: &memShardUnit{data: []byte("bootstrap"), importErr: importErr}}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, tn := range tenants {
				out = append(out, StandaloneUnitSource{
					Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: tn.home, Shard: tn.shard,
					Created: created[id],
					Discard: func(context.Context) error { delete(tenants, id); return nil },
				})
			}
			return out, nil
		}, "")
	}
	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	src := map[string]*tenant{"acme": {home: home, shard: &memShardUnit{data: []byte("acme-snapshot")}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, nil)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := map[string]*tenant{}
	dsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(dst, nil)), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got := string(dst["acme"].shard.data); got != "acme-snapshot" {
		t.Fatalf("restored shard part = %q, want acme-snapshot", got)
	}
	assertSameStore(t, "acme home", home, dst["acme"].home)

	failing := map[string]*tenant{}
	importErr := &StaleSnapshotImportError{ShardID: 1}
	fsvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(failing, importErr)), WithBackupSink(sink)).(*BackupService)
	if _, err := fsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); !errors.As(err, &importErr) {
		t.Fatalf("restore with a failing shard part = %v, want the shard part's error", err)
	}
	if _, ok := failing["acme"]; ok {
		t.Fatal("a unit whose shard part failed left its created tenant behind")
	}
}

// TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails pins that a
// tenant the sources call created is removed when the restore fails before
// the import -- the fence's Acquire refusing, or the request's context being
// cancelled -- with a context that is not cancelled, and that a retry then
// restores onto an empty target.
func TestStandaloneBackup_CreatedTenantDiscardedWhenFenceFails(t *testing.T) {
	ctx := context.Background()
	acquireErr := errors.New("fence refused")
	failAcquire := true
	fence := BackupFenceFunc(func(ctx context.Context) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if failAcquire {
			return nil, acquireErr
		}
		return func() {}, nil
	})
	tenants := map[string]storage.Storage{}
	var discardCtxErr error
	discards := 0
	provider := NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		created := map[string]bool{}
		for _, u := range create {
			if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
				tenants[u.TenantID] = memory.NewStorage()
				created[u.TenantID] = true
			}
		}
		out := []StandaloneUnitSource{}
		for id, home := range tenants {
			out = append(out, StandaloneUnitSource{
				Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: home,
				Created: created[id],
				Discard: func(dctx context.Context) error {
					discards++
					discardCtxErr = dctx.Err()
					delete(tenants, id)
					return nil
				},
			})
		}
		return out, nil
	}, "")

	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	storePart, err := dumpUnit(ctx, home, StandaloneUnitSource{Store: home})
	if err != nil {
		t.Fatalf("dumpUnit: %v", err)
	}
	data := encodeUnitParts(storePart, nil, nil, nil)
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}

	if err := provider.RestoreUnit(ctx, unit, data); !errors.Is(err, acquireErr) {
		t.Fatalf("RestoreUnit with a refusing fence = %v, want the fence's error", err)
	}
	if _, ok := tenants["acme"]; ok || discards != 1 {
		t.Fatalf("refused fence: tenant left registered=%v, discards=%d", ok, discards)
	}

	failAcquire = false
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := provider.RestoreUnit(cctx, unit, data); !errors.Is(err, context.Canceled) {
		t.Fatalf("RestoreUnit with a cancelled context = %v, want context.Canceled", err)
	}
	if _, ok := tenants["acme"]; ok || discards != 2 {
		t.Fatalf("cancelled restore: tenant left registered=%v, discards=%d", ok, discards)
	}
	if discardCtxErr != nil {
		t.Fatalf("Discard ran with a done context: %v", discardCtxErr)
	}

	if err := provider.RestoreUnit(ctx, unit, data); err != nil {
		t.Fatalf("retry RestoreUnit: %v", err)
	}
	assertSameStore(t, "acme home", home, tenants["acme"])
}

// TestStandaloneBackup_AuditRestoreRefusesSymlinkOutsideTrailDir pins that
// the audit part is written, and its emptiness checked, only inside the
// trail's own directory: a dangling audit-events.ndjson symlink to a path
// outside it is refused, and the outside file is never created.
func TestStandaloneBackup_AuditRestoreRefusesSymlinkOutsideTrailDir(t *testing.T) {
	ctx := context.Background()
	dir, outside := t.TempDir(), t.TempDir()
	target := filepath.Join(outside, "planted.ndjson")
	trail := filepath.Join(dir, "audit-events.ndjson")
	if err := os.Symlink(target, trail); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	provider := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return nil, nil
	}, trail)

	var restoreErr *BackupRestoreError
	if err := provider.CheckRestoreTargets(ctx, nil, true); !errors.As(err, &restoreErr) {
		t.Fatalf("CheckRestoreTargets over an escaping symlink = %v, want a BackupRestoreError", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("{\"event\":1}\n")); !errors.As(err, &restoreErr) {
		t.Fatalf("RestoreAudit over an escaping symlink = %v, want a BackupRestoreError", err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the file outside the trail directory exists (Lstat err %v)", err)
	}

	// A regular trail file inside the directory restores, and a second
	// restore onto it is refused as not empty.
	if err := os.Remove(trail); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := provider.CheckRestoreTargets(ctx, nil, true); err != nil {
		t.Fatalf("CheckRestoreTargets on a missing trail: %v", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("{\"event\":1}\n")); err != nil {
		t.Fatalf("RestoreAudit: %v", err)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if err := provider.CheckRestoreTargets(ctx, nil, true); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on a written trail = %v, want RestoreTargetNotEmptyError", err)
	}
	if err := provider.RestoreAudit(ctx, []byte("x\n")); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreAudit onto a written trail = %v, want RestoreTargetNotEmptyError", err)
	}
}

// TestStandaloneBackup_CaptureWaitsForRestore: a restore holds the
// provider's serial lock from its first import to its batch commit, so a
// CreateBackup started between the tenant's shard import and its home
// batch commit waits for the restore and captures both parts.
func TestStandaloneBackup_CaptureWaitsForRestore(t *testing.T) {
	ctx := context.Background()
	type tenant struct {
		home  storage.Storage
		shard *memShardUnit
	}
	var tenantsMu sync.Mutex
	newProvider := func(tenants map[string]*tenant, onImport func()) *LocalUnitProvider {
		fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
		return NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
			tenantsMu.Lock()
			defer tenantsMu.Unlock()
			created := map[string]bool{}
			for _, u := range create {
				if u.Kind == BackupUnitTenant && tenants[u.TenantID] == nil {
					tenants[u.TenantID] = &tenant{home: memory.NewStorage(), shard: &memShardUnit{onImport: onImport}}
					created[u.TenantID] = true
				}
			}
			out := []StandaloneUnitSource{}
			for id, tn := range tenants {
				out = append(out, StandaloneUnitSource{
					Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id}, Store: tn.home, Shard: tn.shard,
					Created: created[id],
				})
			}
			return out, nil
		}, "")
	}
	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	src := map[string]*tenant{"acme": {home: home, shard: &memShardUnit{data: []byte("acme-snapshot")}}}
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(src, nil)), WithBackupSink(sink)).(*BackupService)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	type created struct {
		info *BackupInfo
		err  error
	}
	captured := make(chan created, 1)
	held := true
	dst := map[string]*tenant{}
	var dsvc *BackupService
	var dprov *LocalUnitProvider
	dprov = newProvider(dst, func() {
		// Between the shard import and the home batch commit.
		if dprov.serial.TryLock() {
			dprov.serial.Unlock()
			held = false
		}
		go func() {
			ci, cerr := dsvc.CreateBackup(ctx, standaloneOpts(t))
			captured <- created{ci, cerr}
		}()
	})
	dsvc = mustNewBackupService(t, nil, WithStandaloneUnits(dprov), WithBackupSink(sink)).(*BackupService)
	if _, err := dsvc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if !held {
		t.Fatal("the restore did not hold the capture lock across its import")
	}
	c := <-captured
	if c.err != nil {
		t.Fatalf("concurrent CreateBackup: %v", c.err)
	}

	again := map[string]*tenant{}
	asvc := mustNewBackupService(t, nil, WithStandaloneUnits(newProvider(again, nil)), WithBackupSink(sink)).(*BackupService)
	if _, err := asvc.RestoreBackup(ctx, RestoreOptions{BackupID: c.info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the concurrent capture: %v", err)
	}
	if got := string(again["acme"].shard.data); got != "acme-snapshot" {
		t.Fatalf("captured shard part = %q, want acme-snapshot", got)
	}
	assertSameStore(t, "acme home", home, again["acme"].home)
}

// heldCatalog is a tenant unit's catalog record; onRestore runs as a restore
// is about to write the record, onRead as a capture reads it.
type heldCatalog struct {
	mu        sync.Mutex
	record    []byte
	onRestore func()
	onRead    func()
}

func (c *heldCatalog) ReadRecord(context.Context) ([]byte, error) {
	if c.onRead != nil {
		c.onRead()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.record...), nil
}

func (c *heldCatalog) RestoreRecord(_ context.Context, record []byte) error {
	if c.onRestore != nil {
		c.onRestore()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record = append([]byte(nil), record...)
	return nil
}

// TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord pins Codex round 5
// finding 2: an online restore creates a tenant (its barrier is registered,
// so the node lists it) and is held before it writes the tenant's catalog
// record. A --tenant capture started in that window waits for the restore
// before it lists units or reads catalog records, so the unit it captures
// carries the restored record, never a nil one.
func TestStandaloneBackup_CaptureListsNoTenantBeforeItsRecord(t *testing.T) {
	ctx := context.Background()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}

	home := memory.NewStorage()
	if err := home.Set([]byte("home/key"), []byte("home-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	srcCatalog := &heldCatalog{record: []byte("acme-record")}
	srcProv := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: acme, Store: home, Catalog: srcCatalog}}, nil
	}, "")
	seed, err := srcProv.Capture(ctx, []BackupUnit{acme})
	if err != nil {
		t.Fatalf("source Capture: %v", err)
	}

	var mu sync.Mutex
	var dstHome storage.Storage
	dstCatalog := &heldCatalog{}
	dprov := NewLocalUnitProvider(fence, func(_ context.Context, create []BackupUnit) ([]StandaloneUnitSource, error) {
		mu.Lock()
		defer mu.Unlock()
		created := false
		if len(create) > 0 && dstHome == nil {
			dstHome, created = memory.NewStorage(), true
		}
		if dstHome == nil {
			return nil, nil
		}
		return []StandaloneUnitSource{{Unit: acme, Store: dstHome, Catalog: dstCatalog, Created: created}}, nil
	}, "")

	readDuringRestore := make(chan struct{}, 1)
	waiting := make(chan struct{}, 1)
	restoring := true
	dstCatalog.onRead = func() {
		mu.Lock()
		defer mu.Unlock()
		if restoring {
			readDuringRestore <- struct{}{}
		}
	}
	dprov.onCaptureWait = func() { waiting <- struct{}{} }
	type captured struct {
		out *StandaloneCapture
		err error
	}
	done := make(chan captured, 1)
	dstCatalog.onRestore = func() {
		// The tenant exists on the node; its record is not in yet.
		go func() {
			out, cerr := dprov.Capture(ctx, []BackupUnit{acme})
			done <- captured{out, cerr}
		}()
		<-waiting
		select {
		case <-readDuringRestore:
			t.Error("the capture read the tenant's catalog record while the restore was writing it")
		default:
		}
		mu.Lock()
		restoring = false
		mu.Unlock()
	}
	if err := dprov.RestoreUnit(ctx, acme, seed.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	c := <-done
	if c.err != nil {
		t.Fatalf("concurrent Capture: %v", c.err)
	}
	if len(c.out.Units) != 1 {
		t.Fatalf("concurrent Capture units = %d, want 1", len(c.out.Units))
	}
	_, _, record, _, err := decodeUnitParts(c.out.Units[0].Data)
	if err != nil {
		t.Fatalf("decodeUnitParts: %v", err)
	}
	if string(record) != "acme-record" {
		t.Fatalf("captured catalog record = %q, want acme-record", record)
	}
}

// fenceChecked fails the test when a shard unit is exported outside the
// provider's write fence.
type fenceChecked struct {
	*memShardUnit
	fenced *bool
	t      *testing.T
}

func (f fenceChecked) ExportSnapshot(ctx context.Context) ([]byte, error) {
	if !*f.fenced {
		f.t.Error("shard unit exported outside the write fence")
	}
	return f.memShardUnit.ExportSnapshot(ctx)
}

func assertSameStore(t *testing.T, name string, want, got storage.Storage) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s: unit not restored", name)
	}
	w, g := dumpStore(t, want), dumpStore(t, got)
	if fmt.Sprint(w) != fmt.Sprint(g) {
		t.Fatalf("%s: restored %v, want %v", name, g, w)
	}
}
