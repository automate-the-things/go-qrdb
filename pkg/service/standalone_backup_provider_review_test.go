package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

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
