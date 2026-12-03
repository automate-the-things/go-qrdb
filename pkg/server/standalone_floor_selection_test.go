package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestStandaloneUnits_DatabaseSelectionCarriesItsCompactionFloor checks that
// a database selection restored onto a running engine keeps the compaction
// floor the source held for it (round-6 b): a read below the source's floor
// is refused on the target, as it was on the source, and not answered from
// the history the compaction removed; a read above it is served.
func TestStandaloneUnits_DatabaseSelectionCarriesItsCompactionFloor(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	key := ns + "k"

	src := newLeasedNode(t)
	var revs []int64
	for _, v := range []string{"v1", "v2", "v3"} {
		kv, err := src.mvcc.PutWithLease(ctx, key, []byte(v), 0)
		if err != nil {
			t.Fatalf("Put %s: %v", v, err)
		}
		revs = append(revs, kv.ModRevision)
	}
	compactor, ok := src.mvcc.(interface {
		CompactPrefix(ctx context.Context, prefix string, revision int64) error
	})
	if !ok {
		t.Fatal("the MVCC service does not compact a prefix")
	}
	if err := compactor.CompactPrefix(ctx, ns, revs[1]); err != nil {
		t.Fatalf("CompactPrefix: %v", err)
	}
	if _, err := src.mvcc.GetAtRevision(ctx, key, revs[0]); !compacted(err) {
		t.Fatalf("the source's read below its compaction floor = %v, want a compacted-revision error", err)
	}

	units := NewStandaloneUnits([]string{"db1"})
	units.AttachSystem(src.store, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := units.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dst := newLeasedNode(t)
	dstUnits := NewStandaloneUnits([]string{"db1"})
	dstUnits.AttachSystem(dst.store, dst.host)
	if err := dstUnits.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	if _, err := dst.mvcc.GetAtRevision(ctx, key, revs[0]); !compacted(err) {
		t.Fatalf("the target's read below the restored floor at %d = %v, want a compacted-revision error", revs[0], err)
	}
	kv, err := dst.mvcc.GetAtRevision(ctx, key, revs[2])
	if err != nil || string(kv.Value) != "v3" {
		t.Fatalf("read above the floor at %d = %v, %v; want v3", revs[2], kv, err)
	}
}

// compacted reports whether err refuses a read below a compaction floor.
func compacted(err error) bool {
	var se *service.RevisionCompactedError
	var me *mvcc.RevisionCompactedError
	return errors.As(err, &se) || errors.As(err, &me)
}
