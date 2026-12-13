package service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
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
	// Online, a full restore of a raft backup names the mode mismatch, not
	// the boot-only rule: no selection makes a raft backup restorable here.
	if _, err := standalone.RestoreBackup(ctx, RestoreOptions{BackupID: rInfo.ID, Online: true}); !errors.As(err, &mm) || mm.BackupMode != BackupRunModeRaft {
		t.Fatalf("online standalone restore of a raft backup = %v, want mismatch", err)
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

// renamingShard is a shard whose WriteKeys renames lease ownership records.
type renamingShard struct{ *memShardUnit }

func (renamingShard) RenamesLeaseOwners() bool { return true }

// TestStandaloneBackup_ShardSelectionCarriesLeaseOwners: a database
// selection of a shard that renames lease ownership records reads and
// restores the selected databases' records with them, so a restored lease
// still belongs to its database (#1777); a shard that does not rename them
// is never given them.
func TestStandaloneBackup_ShardSelectionCarriesLeaseOwners(t *testing.T) {
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Databases: []string{"sales"}},
		DatabasePrefix: func(db string) [][]byte { return [][]byte{[]byte("t1/" + db + "/")} },
	}
	owner := []byte(LeaseOwnerKeyPrefix + "t1/sales/")
	other := []byte(LeaseOwnerKeyPrefix + "t1/hr/")

	src.Shard = renamingShard{&memShardUnit{}}
	got := shardPrefixes(src)
	if !hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("the selection %q leaves out the database's lease ownership records", got)
	}
	if hasAnyKeyPrefix(append(bytes.Clone(other), '7'), got) {
		t.Fatalf("the selection %q carries another database's lease ownership records", got)
	}

	src.Shard = &memShardUnit{}
	if got := shardPrefixes(src); hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("a shard that does not rename ownership records is given them: %q", got)
	}
}

// A database restored from a whole unit's dump brings that database's
// compaction floor only: the dump holds every database's floors, and a floor
// of a database the selection leaves out never reaches the target.
func TestStandaloneBackup_SelectionFromWholeDumpStagesOnlyItsFloors(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	mustSet(t, src.store, "floor/db1/", "5")
	mustSet(t, src.store, "floor/db2/", "9")
	whole, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup(whole): %v", err)
	}

	dst := newLeaseTarget(t)
	mustSet(t, dst.store, "floor/db2/", "3")
	if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: whole.ID, Databases: []string{"db1"}}); err != nil {
		t.Fatalf("RestoreBackup(db1): %v", err)
	}
	if got, _ := getString(t, dst.store, "floor/db2/"); got != "3" {
		t.Fatalf("floor/db2/ = %q after restoring db1 only, want the target's own 3", got)
	}
	if _, ok := getString(t, dst.store, "floor/db1/"); !ok {
		t.Fatal("restoring db1 staged no floor for db1")
	}
}

// trailNode serves n's system unit through a provider whose node keeps the
// audit trail file at trail.
func trailNode(t *testing.T, n *leaseNode, sink *mapSink, trail string) *BackupService {
	t.Helper()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{
			Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"db1", "db2"}},
			Store:          n.store,
			DatabasePrefix: leaseDBPrefix,
			Watermark:      n.watermark(),
			LeaseTable:     true,
			LeaseRef:       n.leaseRef,
		}}, nil
	}, trail)
	return mustNewBackupService(t, nil, WithStandaloneUnits(p), WithBackupSink(sink)).(*BackupService)
}

// A full restore of a source that kept no audit trail onto a target whose
// trail holds records is refused, as one from a source with a trail is: the
// target's unrelated trail never stays beside the restored data.
func TestStandaloneBackup_FullRestoreWithoutSourceTrailRefusesTargetTrail(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	info, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	trail := filepath.Join(t.TempDir(), "audit-events.ndjson")
	if err := os.WriteFile(trail, []byte("{\"event\":\"unrelated\"}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	dst := &leaseNode{store: memory.NewStorage()}
	var notEmpty *RestoreTargetNotEmptyError
	for _, part := range []RestorePart{RestorePartAll, RestorePartAudit} {
		_, err := trailNode(t, dst, sink, trail).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Part: part})
		if !errors.As(err, &notEmpty) || notEmpty.Unit != "audit" {
			t.Fatalf("part %v: RestoreBackup onto a written trail = %v, want RestoreTargetNotEmptyError for the audit trail", part, err)
		}
	}
	if _, ok := getString(t, dst.store, "db1/plain"); ok {
		t.Fatal("a refused restore imported the system unit")
	}

	// The same restore onto an empty trail goes through.
	if err := os.Truncate(trail, 0); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if _, err := trailNode(t, dst, sink, trail).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup onto an empty trail: %v", err)
	}
	if got, _ := getString(t, dst.store, "db1/plain"); got != "v" {
		t.Fatalf("db1/plain = %q, want v", got)
	}
}

// A tenant unit's catalog record is read at the cut: a settings change that
// lands before the fence holds writes is in the capture, beside the data.
func TestStandaloneBackup_TenantCatalogRecordReadUnderTheFence(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	home := memory.NewStorage()
	mustSet(t, home, "k", "v")
	catalog := &heldCatalog{record: []byte("settings-before")}
	fenced := false
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		// The last settings write before the fence holds writes.
		catalog.mu.Lock()
		catalog.record = []byte("settings-at-cut")
		catalog.mu.Unlock()
		fenced = true
		return func() { fenced = false }, nil
	})
	var readFenced []bool
	catalog.onRead = func() { readFenced = append(readFenced, fenced) }
	prov := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: acme, Store: home, Catalog: catalog}}, nil
	}, "")
	capt, err := prov.Capture(ctx, []BackupUnit{acme})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if len(capt.Units) != 1 {
		t.Fatalf("captured %d units, want 1", len(capt.Units))
	}
	_, _, record, _, err := decodeUnitParts(capt.Units[0].Data)
	if err != nil {
		t.Fatalf("decodeUnitParts: %v", err)
	}
	if !bytes.Equal(record, []byte("settings-at-cut")) {
		t.Fatalf("captured catalog record = %q, want the record at the cut", record)
	}
	if len(readFenced) != 1 || !readFenced[0] {
		t.Fatalf("catalog reads under the fence = %v, want one fenced read", readFenced)
	}
}

// strictTenantKeys is a node's tenant barriers as the backup sees them: a
// strict tenant's key wraps and unwraps a unit DEK, a tenant absent from
// the map is not strict.
type strictTenantKeys map[string]*TenantUnitKey

func (k strictTenantKeys) key(_ context.Context, tenantID string) (*TenantUnitKey, error) {
	return k[tenantID], nil
}

// newTestTenantKey stands in for a tenant barrier: an AES-GCM key only the
// tenant's unseal yields, never the operator's keywrap key.
func newTestTenantKey(t *testing.T, id string) *TenantUnitKey {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	// A random-nonce AEAD, the only GCM FIPS 140-only mode allows: Seal
	// generates the nonce and prefixes it, Open reads it back.
	gcm, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	return &TenantUnitKey{
		KeyID: id,
		Wrap: func(p []byte) ([]byte, error) {
			return gcm.Seal(nil, nil, p, nil), nil
		},
		Unwrap: func(c []byte) ([]byte, error) {
			return gcm.Open(nil, nil, c, nil)
		},
	}
}

func newStrictService(t *testing.T, n *standaloneNode, sink BackupSink, keys strictTenantKeys) *BackupService {
	t.Helper()
	opts := []BackupServiceOption{WithStandaloneUnits(n.provider().WithTenantKeys(keys.key))}
	if sink != nil {
		opts = append(opts, WithBackupSink(sink))
	}
	return mustNewBackupService(t, nil, opts...).(*BackupService)
}

// DS-11434: a strict-isolation tenant's unit is held under the tenant's own
// key, never under the operator's keywrap key alone, and restores only
// through that tenant's key.
func TestStandaloneTenantBackup_StrictTenantStaysUnderTenantKey(t *testing.T) {
	ctx := context.Background()
	const marker = "strict-marker-5c1e9a"
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", marker, src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)
	opts := standaloneOpts(t)
	info, err := svc.CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	entry, err := svc.loadEntry(ctx, info.ID)
	if err != nil {
		t.Fatalf("loadEntry: %v", err)
	}
	for idx, stored := range entry.shards {
		if bytes.Contains(stored, []byte(marker)) {
			t.Fatalf("artifact %d carries the strict tenant's plaintext", idx)
		}
	}
	_, manifest, err := svc.resolveManifest(ctx, entry, "")
	if err != nil {
		t.Fatalf("resolveManifest: %v", err)
	}
	var acme, globex backupManifestUnit
	for _, mu := range manifest.Units {
		switch mu.TenantID {
		case "acme":
			acme = mu
		case "globex":
			globex = mu
		}
	}
	if acme.KeyHolder != UnitKeyHolderTenant || acme.KeyID != "acme/shamir" || len(acme.WrappedDEK) == 0 {
		t.Fatalf("strict unit key holder = %q/%q, want %q naming the tenant key", acme.KeyHolder, acme.KeyID, UnitKeyHolderTenant)
	}
	if globex.KeyHolder != "" || globex.KeyID != "" {
		t.Fatalf("non-strict unit key holder = %q/%q, want the operator envelope", globex.KeyHolder, globex.KeyID)
	}

	// The operator key alone cannot open the strict unit's DEK.
	opEntry := *entry
	env := *entry.envelope
	env.WrappedDEK = acme.WrappedDEK
	opEntry.envelope = &env
	if _, err := svc.resolveDEK(ctx, &opEntry, ""); err == nil {
		t.Fatal("the strict unit's DEK unwrapped under the operator key")
	}

	// Restore through the tenant's key round-trips, whole and selective.
	full := newStandaloneNode(t)
	if _, err := newStrictService(t, full, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("full RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], full.tenants["acme"])
	assertSameStore(t, "globex", src.tenants["globex"], full.tenants["globex"])
	sel := newStandaloneNode(t)
	if _, err := newStrictService(t, sel, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("selective RestoreBackup: %v", err)
	}
	assertSameStore(t, "acme", src.tenants["acme"], sel.tenants["acme"])

	// A node that does not hold the tenant's key (another key, or none)
	// refuses the unit before any import.
	for name, k := range map[string]strictTenantKeys{
		"no key":    {},
		"other key": {"acme": newTestTenantKey(t, "acme/shamir")},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, k).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
		var unavailable *BackupTenantKeyUnavailableError
		if !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
			t.Fatalf("%s: restore = %v, want *BackupTenantKeyUnavailableError for acme", name, err)
		}
		if len(dst.tenants) != 0 || len(dumpStore(t, dst.system)) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
}

// TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut proves a tenant
// unit is sealed under the key its policy names at the capture's fenced
// cut: a tenant made strict after the backup's first policy read, but
// before its data is captured, is held under its own key, never under the
// operator envelope a cached pre-capture read would pick (DS-11434).
func TestStandaloneTenantBackup_PolicyTightenedBeforeTheCut(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	key := newTestTenantKey(t, "acme/shamir")
	var strict atomic.Bool
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		// The policy write lands just before the fence holds writes.
		strict.Store(true)
		src.fence.Lock()
		return src.fence.Unlock, nil
	})
	provider := NewLocalUnitProvider(fence, src.sources, src.audit).WithTenantKeys(func(_ context.Context, id string) (*TenantUnitKey, error) {
		if id == "acme" && strict.Load() {
			return key, nil
		}
		return nil, nil
	})
	sink := newMapSink()
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(provider), WithBackupSink(sink)).(*BackupService)
	for name, opts := range map[string]BackupOptions{"whole": standaloneOpts(t), "tenant": func() BackupOptions {
		o := standaloneOpts(t)
		o.Tenants = []string{"acme"}
		return o
	}()} {
		t.Run(name, func(t *testing.T) {
			strict.Store(false)
			info, err := svc.CreateBackup(ctx, opts)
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
			for _, mu := range manifest.Units {
				if mu.TenantID == "acme" && (mu.KeyHolder != UnitKeyHolderTenant || mu.KeyID != "acme/shamir") {
					t.Fatalf("acme unit key holder = %q/%q; want the tenant key its policy named at the cut", mu.KeyHolder, mu.KeyID)
				}
			}
		})
	}
}

// DS-11434: no request takes a strict tenant's unit to plaintext.
func TestStandaloneTenantBackup_StrictTenantPlaintextRefused(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	keys := strictTenantKeys{"acme": newTestTenantKey(t, "acme/shamir")}
	sink := newMapSink()
	svc := newStrictService(t, src, sink, keys)

	for name, opts := range map[string]BackupOptions{
		"encryption none":    {Destination: "local", Encryption: EncryptionNone},
		"no encryption":      {Destination: "local"},
		"tenant scoped none": {Destination: "local", Encryption: EncryptionNone, Tenants: []string{"acme"}},
	} {
		_, err := svc.CreateBackup(ctx, opts)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: CreateBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
	}
	// A plaintext request that holds no strict tenant keeps its own error.
	var required *BackupEncryptionRequiredError
	if _, err := svc.CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone, Tenants: []string{"globex"}}); !errors.As(err, &required) {
		t.Fatalf("non-strict plaintext CreateBackup = %v, want *BackupEncryptionRequiredError", err)
	}

	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	for name, ro := range map[string]RestoreOptions{
		"whole":  {BackupID: info.ID, AllowPlaintext: true},
		"tenant": {BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"acme"}},
	} {
		dst := newStandaloneNode(t)
		_, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, ro)
		var refused *BackupStrictTenantPlaintextError
		if !errors.As(err, &refused) || refused.TenantID != "acme" {
			t.Fatalf("%s: RestoreBackup = %v, want *BackupStrictTenantPlaintextError for acme", name, err)
		}
		if len(dst.tenants) != 0 {
			t.Fatalf("%s: a refused restore imported a unit", name)
		}
	}
	// A plaintext opt-in on a restore of non-strict units only is not the
	// strict refusal.
	dst := newStandaloneNode(t)
	if _, err := newStrictService(t, dst, sink, keys).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, AllowPlaintext: true, Tenants: []string{"globex"}}); err != nil {
		t.Fatalf("non-strict RestoreBackup with AllowPlaintext: %v", err)
	}
}

// pinShard is a shard part whose writes take the capture's write fence,
// as a tenant's writes do. Its export, pinned or not, reports that it is
// streaming and then waits for proceed, so a test can write meanwhile.
type pinShard struct {
	mu        sync.Mutex
	data      []byte
	streaming chan struct{}
	proceed   chan struct{}
}

func (s *pinShard) stream(ctx context.Context, data []byte) ([]byte, error) {
	close(s.streaming)
	select {
	case <-s.proceed:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *pinShard) state() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.data...)
}

func (s *pinShard) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return s.stream(ctx, s.state())
}

func (s *pinShard) ImportSnapshot(context.Context, []byte) error { return nil }

func (s *pinShard) PinExport(_ context.Context, _ bool) (StandaloneShardPin, error) {
	return &pinnedShard{s: s, data: s.state()}, nil
}

type pinnedShard struct {
	s    *pinShard
	data []byte
}

func (p *pinnedShard) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return p.s.stream(ctx, p.data)
}

func (p *pinnedShard) ImportSnapshot(context.Context, []byte) error { return nil }

func (p *pinnedShard) Close() error { return nil }

// TestStandaloneBackup_FenceCoversOnlyThePin: a capture holds its write
// fence only while it fixes its point, so a write proceeds while the
// shard's export streams, and the backup holds no write made after the
// point.
func TestStandaloneBackup_FenceCoversOnlyThePin(t *testing.T) {
	var writes sync.Mutex
	fence := BackupFenceFunc(func(context.Context) (func(), error) {
		writes.Lock()
		return writes.Unlock, nil
	})
	shard := &pinShard{data: []byte("before-capture"), streaming: make(chan struct{}), proceed: make(chan struct{})}
	provider := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}, Shard: shard}}, nil
	}, "")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	type result struct {
		capture *StandaloneCapture
		err     error
	}
	captured := make(chan result, 1)
	go func() {
		c, err := provider.Capture(ctx, []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}})
		captured <- result{c, err}
	}()
	<-shard.streaming

	wrote := make(chan struct{})
	go func() {
		writes.Lock()
		shard.mu.Lock()
		shard.data = []byte("after-capture")
		shard.mu.Unlock()
		writes.Unlock()
		close(wrote)
	}()
	select {
	case <-wrote:
	case <-time.After(5 * time.Second):
		close(shard.proceed)
		<-captured
		t.Fatal("a write waited on the fence while the export streamed")
	}
	close(shard.proceed)

	r := <-captured
	if r.err != nil {
		t.Fatalf("Capture: %v", r.err)
	}
	data := r.capture.Units[0].Data
	if !bytes.Contains(data, []byte("before-capture")) || bytes.Contains(data, []byte("after-capture")) {
		t.Fatalf("capture = %q; want the state at the pin, without the later write", data)
	}
}

func TestStandaloneBackupErrors_NameTheirSubject(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&BackupDedicatedStoreError{Unit: "tenant/acme", Database: "vault"}, []string{"tenant/acme", `"vault"`, "dedicated"}},
		{&BackupRunModeMismatchError{BackupID: "b1", BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}, []string{"b1", "raft", "standalone"}},
		{&RestoreTargetNotEmptyError{Unit: "system"}, []string{"system", "not empty"}},
		{&BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}, []string{"shard_ids", "standalone"}},
		{&BackupUnitNotFoundError{Unit: "tenant/gone"}, []string{"tenant/gone", "not found"}},
	} {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q; want it to name %q", tc.err, msg, w)
			}
		}
	}
}

func TestBackupService_PlaintextRestoreGateAndSettleAreAudited(t *testing.T) {
	logger := &spyAuditLogger{}
	svc := mustNewBackupService(t, newMockSnapshotProvider(), WithAuditLogger(logger))
	bs := svc.(*BackupService)
	if err := bs.GatePlaintextRestore(context.Background(), "b1", "/backups/b1"); err != nil {
		t.Fatalf("GatePlaintextRestore: %v", err)
	}
	bs.SettlePlaintextRestore(context.Background(), "b1", "/backups/b1", &BackupRestoreError{BackupID: "b1", Err: errors.New("boom")})
	if logger.emitCalls != 2 {
		t.Fatalf("audit records = %d; want gate + settle", logger.emitCalls)
	}

	logger.emitErr = errors.New("disk full")
	var gateErr *audit.GateError
	if err := bs.GatePlaintextRestore(context.Background(), "b2", "/backups/b2"); !errors.As(err, &gateErr) {
		t.Fatalf("GatePlaintextRestore with an unrecordable audit = %v; want *audit.GateError", err)
	}
}

func TestPlaintextAuditReason_ClassifiesTheFailure(t *testing.T) {
	for want, err := range map[string]error{
		"create-failed":       &BackupCreateError{Err: errors.New("x")},
		"restore-failed":      &BackupRestoreError{Err: errors.New("x")},
		"verification-failed": &BackupVerificationFailedError{Err: errors.New("x")},
		"shard-not-found":     &BackupShardNotFoundError{},
		"checksum-mismatch":   &BackupChecksumMismatchError{},
		"metadata-mismatch":   &BackupMetadataMismatchError{},
		"operation-failed":    errors.New("x"),
	} {
		if got := plaintextAuditReason(err); got != want {
			t.Errorf("plaintextAuditReason(%T) = %q; want %q", err, got, want)
		}
	}
}

func TestLocalUnitProvider_WithSerialSharesTheLock(t *testing.T) {
	var mu sync.Mutex
	p := (&LocalUnitProvider{}).WithSerial(&mu)
	if p.serial != &mu {
		t.Fatal("WithSerial did not take the lock")
	}
}

func TestStandaloneSelection_ExcludesOtherUnitsAndRefusesDedicated(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"orders"}},
		DatabasePrefix: prefix,
		Exclude:        [][]byte{[]byte("orders/tenant-x/")},
	}
	keep := leaseSelects(src)
	if !keep([]byte("orders/a")) || keep([]byte("orders/tenant-x/a")) || keep([]byte("users/a")) {
		t.Fatal("leaseSelects kept the wrong keys")
	}

	scan, sel := selection(src, false)
	if len(scan) != 1 || string(scan[0]) != "orders/" {
		t.Fatalf("scan = %q; want the database prefix", scan)
	}
	if !sel([]byte("orders/a")) || sel([]byte("orders/tenant-x/a")) || sel([]byte("users/a")) {
		t.Fatal("selection kept the wrong keys")
	}

	// Through StoreKey: a stored record of no single key is kept by the
	// exclusion, and selected only if the inner selection takes it.
	src.StoreKey = func(stored []byte) ([]byte, bool) {
		if len(stored) == 0 || stored[0] != '#' {
			return nil, false
		}
		return stored[1:], true
	}
	scan, sel = selection(src, false)
	if len(scan) != 1 || scan[0] != nil {
		t.Fatalf("scan through StoreKey = %q; want the whole store", scan)
	}
	if !sel([]byte("#orders/a")) || sel([]byte("#orders/tenant-x/a")) || sel([]byte("orders/a")) {
		t.Fatal("selection through StoreKey kept the wrong keys")
	}

	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated with no dedicated databases = %v", err)
	}
	src.Dedicated = []string{"vault", "ledger"}
	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated outside the selection = %v", err)
	}
	src.Unit.Databases = nil
	var ded *BackupDedicatedStoreError
	if err := refuseDedicated(src); !errors.As(err, &ded) || ded.Database != "ledger" {
		t.Fatalf("refuseDedicated over a whole unit = %v; want the first dedicated database refused", err)
	}
}

func TestUnitParts_RoundTripAndRefuseMalformedEncodings(t *testing.T) {
	enc := encodeUnitParts([]byte("store"), nil, []byte("catalog"), []byte("vectors"))
	store, shard, catalog, vectors, err := decodeUnitParts(enc)
	if err != nil || string(store) != "store" || len(shard) != 0 || string(catalog) != "catalog" || string(vectors) != "vectors" {
		t.Fatalf("decodeUnitParts = %q, %q, %q, %q, %v", store, shard, catalog, vectors, err)
	}
	for name, data := range map[string][]byte{
		"empty":            nil,
		"length past data": {0x05, 'a'},
		"missing shard":    {0x01, 'a'},
		"missing catalog":  {0x00, 0x00},
		"missing vectors":  {0x00, 0x00, 0x00},
		"trailing bytes":   append(append([]byte(nil), enc...), 0x00),
	} {
		if _, _, _, _, err := decodeUnitParts(data); err == nil {
			t.Errorf("decodeUnitParts(%s) accepted %x", name, data)
		}
	}
}

type databaseShard struct {
	StandaloneShardUnit
	StandaloneShardDatabases
}

func TestSelectsDatabases_NeedsPrefixesAndADatabaseAwareShard(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	for name, tc := range map[string]struct {
		src  StandaloneUnitSource
		want bool
	}{
		"no prefixes":          {StandaloneUnitSource{}, false},
		"store only":           {StandaloneUnitSource{DatabasePrefix: prefix}, true},
		"whole-unit shard":     {StandaloneUnitSource{DatabasePrefix: prefix, Shard: struct{ StandaloneShardUnit }{}}, false},
		"database-aware shard": {StandaloneUnitSource{DatabasePrefix: prefix, Shard: databaseShard{}}, true},
	} {
		if got := selectsDatabases(tc.src); got != tc.want {
			t.Errorf("selectsDatabases(%s) = %v; want %v", name, got, tc.want)
		}
	}
}

func TestWithTenantHost_MarksTheProvider(t *testing.T) {
	p := NewHostShardSnapshotProvider(nil, WithTenantHost())
	if hp, ok := p.(*hostShardSnapshotProvider); !ok || !hp.tenantHost {
		t.Fatalf("provider %T not marked as a tenant host", p)
	}
}

func TestStandaloneBackup_VerifyNamesATamperedOrMissingUnit(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	verifyFails := func(name, want string) {
		t.Helper()
		vr, err := svc.VerifyBackup(ctx, info.ID)
		if err != nil {
			t.Fatalf("%s: VerifyBackup: %v", name, err)
		}
		found := false
		for _, e := range vr.Errors {
			found = found || strings.Contains(e, want)
		}
		if vr.Valid || !found {
			t.Fatalf("%s: VerifyBackup = %+v; want invalid naming %q", name, vr, want)
		}
	}

	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	verifyFails("tampered unit", "digest mismatch")

	delete(artifacts, id)
	verifyFails("missing unit", "not found")
	artifacts[id] = stored
}

// leaseNode is a standalone node whose system store holds two databases and
// the lease table of the engine over it, with a revision watermark and
// compaction floors beside them: the parts a database-selective backup
// carries and restores besides the databases' own records.
type leaseNode struct {
	store   storage.Storage
	reloads int

	// Faults injected into the restore path, one per test case.
	leaseRefErr   error
	stageFloorErr error
	stageErr      error
	reloadErr     error
	openErr       error

	// opened lists the databases a restore brought into service.
	opened []string
}

func leaseDBPrefix(db string) [][]byte { return [][]byte{[]byte(db + "/")} }

func (n *leaseNode) watermark() *StandaloneStoreWatermark {
	return &StandaloneStoreWatermark{
		Of: func(key, _ []byte) (int64, bool) {
			if bytes.HasPrefix(key, []byte("db")) {
				return int64(len(key)), true
			}
			return 0, false
		},
		Stage: func(_ storage.Storage, batch storage.Batch, highest int64) error {
			if n.stageErr != nil {
				return n.stageErr
			}
			return batch.Set([]byte("meta/rev"), []byte(strconv.FormatInt(highest, 10)))
		},
		Reload: func() error {
			n.reloads++
			return n.reloadErr
		},
		Floors: func(_ storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error {
			for _, p := range prefixes {
				emit(append([]byte("floor/"), p...), []byte("7"))
			}
			return nil
		},
		StageFloor: func(_ storage.Storage, batch storage.Batch, key, value []byte) (bool, error) {
			if !bytes.HasPrefix(key, []byte("floor/")) {
				return false, nil
			}
			if n.stageFloorErr != nil {
				return false, n.stageFloorErr
			}
			return true, batch.Set(key, value)
		},
	}
}

// leaseRef rewrites a value "L:<id>" through rebind, as an engine rewrites
// the lease id a stored key's metadata names.
func (n *leaseNode) leaseRef(_, value []byte, rebind func(old int64) int64) ([]byte, error) {
	if n.leaseRefErr != nil {
		return nil, n.leaseRefErr
	}
	s := string(value)
	if !strings.HasPrefix(s, "L:") {
		return value, nil
	}
	id, err := strconv.ParseInt(strings.TrimPrefix(s, "L:"), 10, 64)
	if err != nil {
		return nil, err
	}
	return []byte("L:" + strconv.FormatInt(rebind(id), 10)), nil
}

func (n *leaseNode) service(t *testing.T, sink *mapSink) *BackupService {
	t.Helper()
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	p := NewLocalUnitProvider(fence, func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return []StandaloneUnitSource{{
			Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"db1", "db2"}},
			Store:          n.store,
			DatabasePrefix: leaseDBPrefix,
			Watermark:      n.watermark(),
			LeaseTable:     true,
			LeaseRef:       n.leaseRef,
			OpenDatabases: func(_ context.Context, dbs []string) error {
				if n.openErr != nil {
					return n.openErr
				}
				n.opened = append(n.opened, dbs...)
				return nil
			},
		}}, nil
	}, "")
	return mustNewBackupService(t, nil, WithStandaloneUnits(p), WithBackupSink(sink)).(*BackupService)
}

func mustSet(t *testing.T, st storage.Storage, key, value string) {
	t.Helper()
	if err := st.Set([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
}

func getString(t *testing.T, st storage.Storage, key string) (string, bool) {
	t.Helper()
	v, err := st.Get([]byte(key))
	if err != nil || v == nil {
		return "", false
	}
	return string(v), true
}

// newLeaseSource builds the source node: lease 1 binds db1/a, lease 2 binds
// db2/b, and db1/c names a lease id the table does not hold.
func newLeaseSource(t *testing.T) *leaseNode {
	t.Helper()
	st := memory.NewStorage()
	lr := lease.NewLessor()
	l1, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	l2, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := lr.Bind(st, []byte("db1/a"), l1.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := lr.Bind(st, []byte("db2/b"), l2.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	mustSet(t, st, "db1/a", "L:"+strconv.FormatInt(l1.ID, 10))
	mustSet(t, st, "db1/c", "L:9")
	mustSet(t, st, "db1/plain", "v")
	mustSet(t, st, "db2/b", "L:"+strconv.FormatInt(l2.ID, 10))
	return &leaseNode{store: st}
}

// newLeaseTarget builds a target whose own lease table already holds lease
// 1 (binding db2/x), so a restored lease must take a new id above it.
func newLeaseTarget(t *testing.T) *leaseNode {
	t.Helper()
	st := memory.NewStorage()
	lr := lease.NewLessor()
	l, err := lr.Grant(st, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := lr.Bind(st, []byte("db2/x"), l.ID); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	mustSet(t, st, "db2/x", "L:"+strconv.FormatInt(l.ID, 10))
	return &leaseNode{store: st}
}

// TestStandaloneBackup_DatabaseSelectionCarriesLeasesAndFloors backs up one
// database of a store that holds a lease table, a revision watermark and
// compaction floors, and restores it onto a target with leases of its own:
// the database's records, its keys' lease bindings (under new ids above the
// target's sequence, every lease reference rewritten), its floors and the
// watermark all arrive, and nothing of the other database does.
func TestStandaloneBackup_DatabaseSelectionCarriesLeasesAndFloors(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)

	sel := standaloneOpts(t)
	sel.Databases = []string{"db1"}
	selInfo, err := src.service(t, sink).CreateBackup(ctx, sel)
	if err != nil {
		t.Fatalf("CreateBackup(db1): %v", err)
	}
	whole, err := src.service(t, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup(whole): %v", err)
	}

	for name, id := range map[string]string{"selection backup": selInfo.ID, "whole backup": whole.ID} {
		dst := newLeaseTarget(t)
		if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id, Databases: []string{"db1"}}); err != nil {
			t.Fatalf("%s: RestoreBackup(db1): %v", name, err)
		}
		if got, _ := getString(t, dst.store, "db1/a"); got != "L:2" {
			t.Fatalf("%s: db1/a = %q, want its lease under the new id L:2", name, got)
		}
		if got, _ := getString(t, dst.store, "db1/c"); got != "L:"+strconv.FormatInt(lease.NoLease, 10) {
			t.Fatalf("%s: db1/c = %q, want a lease the restore did not bring to be no lease", name, got)
		}
		if got, _ := getString(t, dst.store, "db1/plain"); got != "v" {
			t.Fatalf("%s: db1/plain = %q, want v", name, got)
		}
		if got, _ := getString(t, dst.store, "db2/x"); got != "L:1" {
			t.Fatalf("%s: target's own db2/x = %q, want it untouched", name, got)
		}
		if _, ok := getString(t, dst.store, "db2/b"); ok {
			t.Fatalf("%s: restore of db1 brought db2/b", name)
		}
		if got, ok := getString(t, dst.store, "floor/db1/"); name == "selection backup" && (!ok || got != "7") {
			t.Fatalf("%s: floor/db1/ = %q (%v), want the selection's compaction floor", name, got, ok)
		}
		if _, ok := getString(t, dst.store, "meta/rev"); !ok {
			t.Fatalf("%s: restore staged no revision watermark", name)
		}
		if dst.reloads != 1 {
			t.Fatalf("%s: watermark reloads = %d, want 1", name, dst.reloads)
		}
		if len(dst.opened) != 1 || dst.opened[0] != "db1" {
			t.Fatalf("%s: databases brought into service = %v, want [db1]", name, dst.opened)
		}
		recs, err := lease.SelectedRecords(dst.store, func(k []byte) bool { return bytes.HasPrefix(k, []byte("db1/")) })
		if err != nil {
			t.Fatalf("%s: SelectedRecords: %v", name, err)
		}
		if len(recs) == 0 {
			t.Fatalf("%s: the target holds no lease binding for db1/a", name)
		}

		// The database is now in: a second restore of it is refused.
		var notEmpty *RestoreTargetNotEmptyError
		if _, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: id, Databases: []string{"db1"}}); !errors.As(err, &notEmpty) {
			t.Fatalf("%s: second restore = %v, want *RestoreTargetNotEmptyError", name, err)
		}
	}
}

// TestStandaloneBackup_DatabaseSelectionRestoreFaults: a fault in any of the
// staged parts (lease reference, compaction floor, watermark, reload) fails
// the restore with a BackupRestoreError and leaves none of the database's
// records on the target: a fault after the commit takes them back out.
func TestStandaloneBackup_DatabaseSelectionRestoreFaults(t *testing.T) {
	ctx := context.Background()
	sink := newMapSink()
	src := newLeaseSource(t)
	sel := standaloneOpts(t)
	sel.Databases = []string{"db1"}
	info, err := src.service(t, sink).CreateBackup(ctx, sel)
	if err != nil {
		t.Fatalf("CreateBackup(db1): %v", err)
	}
	boom := errors.New("boom")
	cases := []struct {
		name      string
		set       func(n *leaseNode)
		committed bool
	}{
		{"lease reference", func(n *leaseNode) { n.leaseRefErr = boom }, false},
		{"compaction floor", func(n *leaseNode) { n.stageFloorErr = boom }, false},
		{"watermark stage", func(n *leaseNode) { n.stageErr = boom }, false},
		{"watermark reload", func(n *leaseNode) { n.reloadErr = boom }, false},
		{"open databases", func(n *leaseNode) { n.openErr = boom }, false},
	}
	for _, tc := range cases {
		dst := newLeaseTarget(t)
		tc.set(dst)
		_, err := dst.service(t, sink).RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Databases: []string{"db1"}})
		var rerr *BackupRestoreError
		if !errors.As(err, &rerr) || !errors.Is(err, boom) {
			t.Fatalf("%s: RestoreBackup = %v, want a *BackupRestoreError wrapping the fault", tc.name, err)
		}
		if _, ok := getString(t, dst.store, "db1/plain"); ok != tc.committed {
			t.Fatalf("%s: db1/plain on the target = %v, want %v", tc.name, ok, tc.committed)
		}
	}
}

// TestBackupTenantKeyErrors pins the messages and wrapping of the strict
// tenant's backup-key errors (DS-11434): the unit stays under the tenant's
// key, never plaintext.
func TestBackupTenantKeyErrors(t *testing.T) {
	plain := (&BackupStrictTenantPlaintextError{TenantID: "acme"}).Error()
	if !strings.Contains(plain, "acme") || !strings.Contains(plain, "never plaintext") {
		t.Fatalf("BackupStrictTenantPlaintextError = %q", plain)
	}
	cause := errors.New("sealed")
	unavail := &BackupTenantKeyUnavailableError{TenantID: "acme", Err: cause}
	if !strings.Contains(unavail.Error(), "acme") || !strings.Contains(unavail.Error(), "sealed") {
		t.Fatalf("BackupTenantKeyUnavailableError = %q", unavail.Error())
	}
	if !errors.Is(unavail, cause) {
		t.Fatal("BackupTenantKeyUnavailableError does not unwrap to its cause")
	}
	if bare := (&BackupTenantKeyUnavailableError{TenantID: "acme"}).Error(); strings.Contains(bare, "sealed") {
		t.Fatalf("BackupTenantKeyUnavailableError without a cause = %q", bare)
	}
}

// TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings: the
// system unit's whole-store dump (StoreKey mvcc.StoredSelectionKey, the
// lease table on) leaves out the lease binding of a key another unit
// carries -- a strict barrier tenant's key name would otherwise sit under
// the system envelope -- and keeps the binding of its own key and the
// lease table's other records.
func TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings(t *testing.T) {
	tenantKey := []byte("t/strict-a/default/secret-name")
	ownKey := []byte("t/__sys/default/k")
	src := StandaloneUnitSource{
		Unit: BackupUnit{Kind: BackupUnitSystem},
		// mvcc.StoredSelectionKey returns a lease-table key as stored (this
		// package cannot import mvcc).
		StoreKey:   func(stored []byte) ([]byte, bool) { return stored, true },
		Exclude:    [][]byte{[]byte("t/strict-a/")},
		LeaseTable: true,
	}
	_, keep := storeSelection(src)

	binding := func(k []byte) []byte { return append([]byte(lease.TablePrefix+"b/"), k...) }
	if keep(binding(tenantKey)) {
		t.Fatal("the system unit kept the lease binding of a key the strict tenant's unit carries")
	}
	if !keep(binding(ownKey)) {
		t.Fatal("the system unit dropped the lease binding of its own key")
	}
	if !keep([]byte(lease.TablePrefix + "l/\x00\x00\x00\x00\x00\x00\x00\x01")) {
		t.Fatal("the system unit dropped a lease record")
	}
	if bound, ok := lease.BoundKey(binding(tenantKey)); !ok || string(bound) != string(tenantKey) {
		t.Fatalf("BoundKey = %q, %v; want the bound key", bound, ok)
	}
	if _, ok := lease.BoundKey(ownKey); ok {
		t.Fatal("BoundKey took a key outside the lease table for a binding")
	}
}
