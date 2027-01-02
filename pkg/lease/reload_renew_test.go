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

package lease

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A renewal that runs beside an online restore (Reload) of the lease table is
// never lost: it lands either before Reload copies the deadline or on the
// replacement lease after it. Both renewal paths hold to it.
func TestReload_ConcurrentRenewalIsNotLost(t *testing.T) {
	t.Run("Reload starts inside RenewLocal", reloadDuringLocalRenewal)
	t.Run("Reload starts inside KeepAlive", reloadDuringReplicatedRenewal)
	for name, renew := range map[string]func(lr *Lessor, w Writer, id int64) (*Lease, error){
		"RenewLocal": func(lr *Lessor, _ Writer, id int64) (*Lease, error) { return lr.RenewLocal(id) },
		"KeepAlive":  func(lr *Lessor, w Writer, id int64) (*Lease, error) { return lr.KeepAlive(w, id) },
	} {
		t.Run(name, func(t *testing.T) {
			st := memory.NewStorage()
			clk := newFakeClock()
			var leading atomic.Bool
			leading.Store(true)
			lr := leaderLessor(t, clk, &leading)
			l, err := lr.Grant(st, 10)
			if err != nil {
				t.Fatal(err)
			}

			for i := range 300 {
				clk.Advance(8 * time.Second)
				var wg sync.WaitGroup
				wg.Go(func() {
					if err := lr.Reload(st); err != nil {
						t.Errorf("Reload: %v", err)
					}
				})
				wg.Go(func() {
					if _, err := renew(lr, st, l.ID); err != nil {
						t.Errorf("renewal: %v", err)
					}
				})
				wg.Wait()
				if got := lr.Lookup(l.ID).RemainingTTL; got != 10 {
					t.Fatalf("round %d: remaining after a renewal beside Reload = %d, want 10", i, got)
				}
			}
		})
	}
}

// hookClock runs hook once, on the first Now after it is set.
type hookClock struct {
	clock.Clock
	hook atomic.Pointer[func()]
}

func (c *hookClock) Now() time.Time {
	if hook := c.hook.Swap(nil); hook != nil {
		(*hook)()
	}
	return c.Clock.Now()
}

// hookWriter runs hook ahead of every Set.
type hookWriter struct {
	Writer
	hook func()
}

func (w hookWriter) Set(key, value []byte) error {
	w.hook()
	return w.Writer.Set(key, value)
}

// reloadBeside returns a function that starts a Reload of lr from st and
// gives it time to run as far as it can, and one that waits for its end.
func reloadBeside(t *testing.T, lr *Lessor, st storage.Reader) (start, wait func()) {
	t.Helper()
	done := make(chan struct{})
	start = func() {
		go func() {
			defer close(done)
			if err := lr.Reload(st); err != nil {
				t.Errorf("Reload: %v", err)
			}
		}()
		select {
		case <-done:
		case <-time.After(50 * time.Millisecond):
		}
	}
	return start, func() { <-done }
}

// A Reload that starts once RenewLocal has found its lease does not swap the
// lease out before the renewal reaches it.
func reloadDuringLocalRenewal(t *testing.T) {
	st := memory.NewStorage()
	fake := newFakeClock()
	clk := &hookClock{Clock: fake}
	lr := NewLessor(WithClock(clk))
	leading := func() bool { return true }
	lr.leader.Store(&leading)
	l, err := lr.Grant(st, 10)
	if err != nil {
		t.Fatal(err)
	}
	fake.Advance(8 * time.Second)

	start, wait := reloadBeside(t, lr, st)
	clk.hook.Store(&start)
	if _, err := lr.RenewLocal(l.ID); err != nil {
		t.Fatalf("RenewLocal: %v", err)
	}
	wait()
	if got := lr.Lookup(l.ID).RemainingTTL; got != 10 {
		t.Fatalf("remaining after a renewal beside Reload = %d, want 10", got)
	}
}

// A Reload that starts while KeepAlive is writing its renewal record takes
// that record up: read before the write, the table would leave the lease
// without the index that rejects an older checkpoint.
func reloadDuringReplicatedRenewal(t *testing.T) {
	st := memory.NewStorage()
	lr := NewLessor(WithClock(newFakeClock()))
	l, err := lr.Grant(st, 10)
	if err != nil {
		t.Fatal(err)
	}
	log := &raftLog{}
	log.startRecording(t, st, lr)

	start, wait := reloadBeside(t, lr, st)
	index := log.keepAlive(t, hookWriter{Writer: st, hook: start}, l.ID, lr)
	wait()
	if got := lr.leases[l.ID].renewIndex; got != index {
		t.Fatalf("renewal index after a renewal beside Reload = %d, want %d", got, index)
	}
}

// Reload keeps a held lease's deadline where Restore restarts it, starts an
// imported lease's TTL, restarts one whose granted TTL changed, and revokes
// one the table no longer holds.
func TestReload_KeepsOnlyLiveDeadlines(t *testing.T) {
	st := memory.NewStorage()
	clk := newFakeClock()
	lr := NewLessor(WithClock(clk))
	var ids [3]int64
	for i := range ids {
		l, err := lr.Grant(st, 100)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = l.ID
	}
	kept, regranted, dropped := ids[0], ids[1], ids[2]
	revoked := lr.leases[dropped].revokec

	clk.Advance(60 * time.Second)
	imported, err := StageSelectedIDs(st, st, []Record{
		{Key: leaseRecordKey(1), Value: encodeInt64(50)},
		BindingRecord([]byte("k"), 1),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(st.Set(leaseRecordKey(regranted), encodeInt64(200)), st.Delete(leaseRecordKey(dropped))); err != nil {
		t.Fatal(err)
	}
	if err := lr.Reload(st); err != nil {
		t.Fatalf("Reload: %v", err)
	}

	for id, want := range map[int64]int64{kept: 40, regranted: 200, imported[1]: 50} {
		if got := lr.Lookup(id); got == nil || got.RemainingTTL != want {
			t.Errorf("lease %d after Reload = %+v, want %ds remaining", id, got, want)
		}
	}
	if got := lr.LeaseOf([]byte("k")); got != imported[1] {
		t.Errorf("LeaseOf(k) = %d, want the imported lease %d", got, imported[1])
	}
	if lr.Has(dropped) {
		t.Error("Reload kept a lease the table no longer holds")
	}
	select {
	case <-revoked:
	default:
		t.Error("Reload did not close the dropped lease's revoke channel")
	}

	if err := lr.Restore(st); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got := lr.Lookup(kept).RemainingTTL; got != 100 {
		t.Errorf("remaining after Restore = %d, want the full 100", got)
	}
}

// A checkpoint proposed before Reload and applied after it must still find
// its lease unrenewed, so Reload keeps the mark that makes RenewLocal refuse.
func TestReload_KeepsAPendingCheckpointMark(t *testing.T) {
	st := memory.NewStorage()
	var leading atomic.Bool
	leading.Store(true)
	lr := leaderLessor(t, newFakeClock(), &leading)
	l, err := lr.Grant(st, 600)
	if err != nil {
		t.Fatal(err)
	}
	lr.dueCheckpoints(1, time.Minute, false)

	if err := lr.Reload(st); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	var ce *CheckpointedError
	if _, err := lr.RenewLocal(l.ID); !errors.As(err, &ce) {
		t.Fatalf("RenewLocal with a checkpoint pending across Reload = %v, want *CheckpointedError", err)
	}
}

// grantOnRead is a table reader that starts a grant when Reload first reads
// through it, and gives the grant time to finish.
type grantOnRead struct {
	storage.Reader
	once  sync.Once
	grant func()
}

func (g *grantOnRead) NewIterator(o *storage.IteratorOptions) storage.Iterator {
	it := g.Reader.NewIterator(o)
	g.once.Do(g.grant)
	return it
}

// A grant that writes the table while Reload reads it is not dropped from
// memory by the swap: Reload holds the lessor from the read to the swap.
func TestReload_ConcurrentGrantIsNotLost(t *testing.T) {
	st := memory.NewStorage()
	lr := NewLessor()
	granted := make(chan int64, 1)
	r := &grantOnRead{Reader: st, grant: func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			l, err := lr.Grant(st, 30)
			if err != nil {
				t.Errorf("Grant: %v", err)
				granted <- NoLease
				return
			}
			granted <- l.ID
		}()
		select {
		case <-done:
		case <-time.After(50 * time.Millisecond):
		}
	}}
	if err := lr.Reload(r); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if id := <-granted; id == NoLease || !lr.Has(id) {
		t.Fatalf("lease %d granted beside Reload is not held", id)
	}
}

func TestReload_CorruptTableChangesNothing(t *testing.T) {
	st := memory.NewStorage()
	lr, a, _ := persistedLessor(t, st)
	if err := st.Set(leaseRecordKey(a), []byte("x")); err != nil {
		t.Fatal(err)
	}
	before := lr.Count()
	var ce *CorruptTableError
	if err := lr.Reload(st); !errors.As(err, &ce) {
		t.Fatalf("Reload of a corrupt table = %v, want *CorruptTableError", err)
	}
	if !lr.Has(a) || lr.Count() != before {
		t.Fatalf("a failed Reload changed the lessor: %d leases, want %d", lr.Count(), before)
	}
}
