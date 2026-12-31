package engine

import (
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// leaseTableRecords copies every lease-table record stg holds.
func leaseTableRecords(t *testing.T, stg storage.Storage) []lease.Record {
	t.Helper()
	iter := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = iter.Close() }()
	var recs []lease.Record
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		if lease.IsTableKey(iter.Key()) {
			recs = append(recs, lease.Record{Key: slices.Clone(iter.Key()), Value: slices.Clone(iter.Value())})
		}
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	return recs
}

// TestMVCCEngine_ReloadLeasesKeepsLiveDeadlines drives an online restore
// that brings one lease back into the lease table beside a live lease the
// restore does not touch. Reloading the lessor must hold the imported lease
// and leave the live lease's deadline where it was: a reload that restarted
// every TTL from now would keep the near-expiry lease (and its keys) alive
// past its deadline.
func TestMVCCEngine_ReloadLeasesKeepsLiveDeadlines(t *testing.T) {
	clk := clocktest.New()
	lr := lease.NewLessor(lease.WithClock(clk))
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lr))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}

	const live, imported = int64(1), int64(2)
	encode := func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cmd
	}
	applyLeaseCmd(t, eng, 1, encode(protocol.EncodeLeaseGrant(10)))
	applyLeaseCmd(t, eng, 2, encode(protocol.EncodeLeaseGrant(60)))
	if lr.Lookup(live) == nil || lr.Lookup(imported) == nil {
		t.Fatalf("granted leases %d and %d not held", live, imported)
	}
	// The backup's lease table holds both leases; the imported one is then
	// revoked on the live node, and the restore brings it back.
	backup := leaseTableRecords(t, stg)
	applyLeaseCmd(t, eng, 3, encode(protocol.EncodeLeaseRevoke(imported)))
	if lr.Lookup(imported) != nil {
		t.Fatalf("revoked lease %d still held", imported)
	}

	clk.Advance(8 * time.Second)
	for _, r := range backup {
		if err := stg.Set(r.Key, r.Value); err != nil {
			t.Fatalf("restore lease record: %v", err)
		}
	}
	if err := eng.ReloadLeases(); err != nil {
		t.Fatalf("ReloadLeases: %v", err)
	}
	if lr.Lookup(imported) == nil {
		t.Fatalf("imported lease %d not held after ReloadLeases", imported)
	}

	clk.Advance(3 * time.Second)
	expired := lr.ExpiredLeaseIDs()
	if !slices.Contains(expired, live) {
		t.Fatalf("live lease %d (TTL 10s, 11s elapsed) not expired after the restore: expired = %v", live, expired)
	}
	if slices.Contains(expired, imported) {
		t.Fatalf("imported lease %d expired 3s after its restore: expired = %v", imported, expired)
	}
}
