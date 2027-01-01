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

package server

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// wantRefusedByFence checks err is the fence's refusal and names tenantID.
func wantRefusedByFence(t *testing.T, what string, err error, tenantID string) {
	t.Helper()
	var hostErr *TenantHostError
	if !errors.Is(err, ErrTenantBackupInProgress) || !errors.As(err, &hostErr) || hostErr.TenantID != tenantID {
		t.Fatalf("%s = %v; want ErrTenantBackupInProgress for tenant %s", what, err, tenantID)
	}
}

// TestTenantHostRegistry_FenceWritesHoldsEveryTenantWriter holds the tenant
// write fence and checks both tenant write paths, the tenant Host's proposals
// and the standalone home admission: each is refused, for a tenant whose Host
// runs and for one whose Host starts under the fence, nothing refused is
// written, and both write again once the fence is released.
func TestTenantHostRegistry_FenceWritesHoldsEveryTenantWriter(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "late")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	acme, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	if err := acme.KV.Put(ctx, "k", []byte("before")); err != nil {
		t.Fatalf("KV.Put before the fence: %v", err)
	}

	release, err := hostReg.fenceWrites(ctx)
	if err != nil {
		t.Fatalf("fenceWrites: %v", err)
	}
	late, err := hostReg.Services(ctx, "late")
	if err != nil {
		t.Fatalf("Services late under the fence: %v", err)
	}
	wantRefusedByFence(t, "KV.Put under the fence", acme.KV.Put(ctx, "k", []byte("during")), "acme")
	wantRefusedByFence(t, "MVCC.Put under the fence", acme.MVCC.Put(ctx, "m", []byte("during")), "acme")
	wantRefusedByFence(t, "KV.Put on a Host started under the fence", late.KV.Put(ctx, "k", []byte("during")), "late")
	_, err = hostReg.AdmitHome("acme")
	wantRefusedByFence(t, "AdmitHome under the fence", err, "acme")
	if got, err := getWhenReadable(ctx, t, acme.KV.Get, "k"); err != nil || string(got) != "before" {
		t.Fatalf("KV.Get under the fence = %q, %v; want before", got, err)
	}
	release()

	for name, svc := range map[string]*DatabaseServices{"acme": acme, "late": late} {
		if err := svc.KV.Put(ctx, "k", []byte("after")); err != nil {
			t.Fatalf("%s KV.Put after release: %v", name, err)
		}
		if got, err := getWhenReadable(ctx, t, svc.KV.Get, "k"); err != nil || string(got) != "after" {
			t.Fatalf("%s KV.Get after release = %q, %v; want after", name, got, err)
		}
	}
	done, err := hostReg.AdmitHome("acme")
	if err != nil {
		t.Fatalf("AdmitHome after release: %v", err)
	}
	done()
}

// TestTenantHostRegistry_FenceWritesDrainsAdmittedWrites takes the fence
// while a home operation is in flight: new operations are refused at once,
// but the fence does not hold until that operation ends. A second release
// does nothing.
func TestTenantHostRegistry_FenceWritesDrainsAdmittedWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hostReg := NewTenantHostRegistry(nil, nil, volTestLogger())
		inflight, err := hostReg.AdmitHome("acme")
		if err != nil {
			t.Fatalf("AdmitHome: %v", err)
		}
		held := make(chan func(), 1)
		go func() {
			release, err := hostReg.fenceWrites(context.Background())
			if err != nil {
				t.Errorf("fenceWrites: %v", err)
			}
			held <- release
		}()
		synctest.Wait()
		if len(held) != 0 {
			t.Fatal("the fence held with a write in flight")
		}
		_, err = hostReg.AdmitHome("other")
		wantRefusedByFence(t, "AdmitHome while the fence drains", err, "other")

		inflight()
		inflight() // a second end of one operation does not count twice
		release := <-held
		if release == nil {
			t.FailNow()
		}
		_, err = hostReg.AdmitHome("acme")
		wantRefusedByFence(t, "AdmitHome under the drained fence", err, "acme")
		release()

		again, err := hostReg.fenceWrites(context.Background())
		if err != nil {
			t.Fatalf("fenceWrites after release: %v", err)
		}
		release() // the first fence's, which must not end the second
		_, err = hostReg.AdmitHome("acme")
		wantRefusedByFence(t, "AdmitHome after a stale release", err, "acme")
		again()
		if _, err := hostReg.AdmitHome("acme"); err != nil {
			t.Fatalf("AdmitHome after release: %v", err)
		}
	})
}

// TestTenantHostRegistry_FenceWritesCountsNoRefusedHome: a home operation the
// migration guard refuses leaves no write in flight for the fence to wait on.
func TestTenantHostRegistry_FenceWritesCountsNoRefusedHome(t *testing.T) {
	hostReg := NewTenantHostRegistry(nil, nil, volTestLogger())
	hostReg.migrating.Store("acme", struct{}{})
	if _, err := hostReg.AdmitHome("acme"); !errors.Is(err, ErrTenantMigrationInProgress) {
		t.Fatalf("AdmitHome during a migration = %v; want ErrTenantMigrationInProgress", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release, err := hostReg.fenceWrites(ctx)
	if err != nil {
		t.Fatalf("fenceWrites: %v", err)
	}
	release()
}

// TestTenantHostRegistry_FenceWritesNilRegistry fences nothing.
func TestTenantHostRegistry_FenceWritesNilRegistry(t *testing.T) {
	var r *TenantHostRegistry
	release, err := r.fenceWrites(context.Background())
	if err != nil {
		t.Fatalf("nil fenceWrites: %v", err)
	}
	release()
}

// TestTenantWriteFence_SecondHoldWaitsForTheFirstRelease: two holders never
// hold together, and a second that gives up does not end the first's hold.
func TestTenantWriteFence_SecondHoldWaitsForTheFirstRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f tenantWriteFence
		first, err := f.hold(context.Background())
		if err != nil {
			t.Fatalf("first hold: %v", err)
		}
		short, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if release, err := f.hold(short); !errors.Is(err, context.DeadlineExceeded) || release != nil {
			t.Fatalf("hold while held, ctx ending = %v; want context.DeadlineExceeded", err)
		}
		if _, ok := f.admit(); ok {
			t.Fatal("a second hold that gave up released the first")
		}

		second := make(chan func(), 1)
		go func() {
			release, err := f.hold(context.Background())
			if err != nil {
				t.Errorf("second hold: %v", err)
			}
			second <- release
		}()
		synctest.Wait()
		if len(second) != 0 {
			t.Fatal("the second hold did not wait for the first release")
		}
		first()
		release := <-second
		if release == nil {
			t.FailNow()
		}
		if _, ok := f.admit(); ok {
			t.Fatal("a write was admitted under the second hold")
		}
		release()
		if _, ok := f.admit(); !ok {
			t.Fatal("no write is admitted after both releases")
		}
	})
}

// TestTenantWriteFence_HoldGivesUpOnAWriteInFlight: a hold whose ctx ends
// before the write in flight does, or had ended before it began, holds
// nothing.
func TestTenantWriteFence_HoldGivesUpOnAWriteInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f tenantWriteFence
		inflight, ok := f.admit()
		if !ok {
			t.Fatal("admit on a free fence refused")
		}
		short, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if release, err := f.hold(short); !errors.Is(err, context.DeadlineExceeded) || release != nil {
			t.Fatalf("hold with a write in flight = %v; want context.DeadlineExceeded", err)
		}
		other, ok := f.admit()
		if !ok {
			t.Fatal("the hold that gave up still refuses writes")
		}
		other()
		inflight()

		if release, err := f.hold(short); !errors.Is(err, context.DeadlineExceeded) || release != nil {
			t.Fatalf("hold with an ended ctx = %v; want context.DeadlineExceeded", err)
		}
		release, err := f.hold(context.Background())
		if err != nil {
			t.Fatalf("hold after the write ended: %v", err)
		}
		release()
	})
}

// proposalCounter is a Raft host that applies every proposal, calling
// onPropose, when set, while it runs.
type proposalCounter struct {
	raftbackend.QuicraftHost
	proposals int
	onPropose func()
}

func (p *proposalCounter) SyncPropose(context.Context, uint64, []byte) (sm.Result, error) {
	p.proposals++
	if p.onPropose != nil {
		p.onPropose()
	}
	return sm.Result{Value: 7}, nil
}

// TestFencedHost_RefusesProposalsWhileTheFenceIsHeld: neither way to propose
// reaches Raft under the fence, both do without it, and each counts as a
// write in flight until Raft has answered.
func TestFencedHost_RefusesProposalsWhileTheFenceIsHeld(t *testing.T) {
	ctx := context.Background()
	fence := &tenantWriteFence{}
	inner := &proposalCounter{}
	host := fencedHost{volumeHostAdapter: &volumeHostAdapter{HostAdapter: raftbackend.NewWithInner(nil, inner)}, tenantID: "acme", fence: fence}
	for name, propose := range map[string]func() (sm.Result, error){
		"SyncPropose":     func() (sm.Result, error) { return host.SyncPropose(ctx, 1, []byte("x")) },
		"ProposeWithMode": func() (sm.Result, error) { return host.ProposeWithMode(ctx, 1, []byte("x"), writemode.Batched) },
	} {
		t.Run(name, func(t *testing.T) {
			release, err := fence.hold(ctx)
			if err != nil {
				t.Fatalf("hold: %v", err)
			}
			inner.proposals = 0
			_, err = propose()
			wantRefusedByFence(t, name+" under the fence", err, "acme")
			if inner.proposals != 0 {
				t.Fatal("a refused proposal reached Raft")
			}
			release()

			inflight := 0
			inner.onPropose = func() { inflight = fence.inflight }
			if res, err := propose(); err != nil || res.Value != 7 {
				t.Fatalf("%s after release = %+v, %v; want Raft's result", name, res, err)
			}
			if inner.proposals != 1 || inflight != 1 || fence.inflight != 0 {
				t.Fatalf("proposals %d, in flight during %d and after %d; want 1, 1, 0", inner.proposals, inflight, fence.inflight)
			}
		})
	}
}
