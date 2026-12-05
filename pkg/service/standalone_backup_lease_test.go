package service

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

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
// the restore with a BackupRestoreError, and a fault before the commit
// leaves none of the database's records on the target.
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
		{"watermark reload", func(n *leaseNode) { n.reloadErr = boom }, true},
		{"open databases", func(n *leaseNode) { n.openErr = boom }, true},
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
