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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// planGateMVCC holds the first applying restore until a second restore has
// priced its plan (or a short wait passes), so two restores priced against
// the same state is the interleaving the test drives, not a timing accident.
type planGateMVCC struct {
	service.MVCCKVServicer
	mu         sync.Mutex
	applyMu    sync.Mutex
	dryRuns    int
	applies    int
	firstApply chan struct{} // closed when the first restore waits to apply
	secondPlan chan struct{}
}

func (g *planGateMVCC) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	g.mu.Lock()
	first := false
	if req.DryRun {
		g.dryRuns++
		if g.dryRuns == 2 {
			close(g.secondPlan)
		}
	} else {
		g.applies++
		first = g.applies == 1
		if first {
			close(g.firstApply)
		}
	}
	g.mu.Unlock()
	if first {
		select {
		case <-g.secondPlan:
		case <-time.After(300 * time.Millisecond):
		}
	}
	if req.DryRun {
		return g.MVCCKVServicer.RestoreToRevision(ctx, req)
	}
	// The applies run one after the other, so the second never meets the
	// first's writer lock: the interleaving under test is the pricing.
	g.applyMu.Lock()
	defer g.applyMu.Unlock()
	return g.MVCCKVServicer.RestoreToRevision(ctx, req)
}

// Two restores of one database to the same revision, the second priced while
// the first waits to apply, must not both be credited the pages the restore
// truncates: the tenant's usage moves by the stored bytes the two removed.
func TestQuotaMVCCService_ConcurrentSQLiteRestoresCreditRemovedPagesOnce(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)
			a.commitPages(t, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56)
			a.assertPages(t, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56)

			resolved, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			wrapped, ok := resolved.(*quotaMVCCService)
			if !ok {
				t.Fatalf("MVCCService = %T, want *quotaMVCCService", resolved)
			}
			gate := &planGateMVCC{
				MVCCKVServicer: wrapped.mvcc,
				firstApply:     make(chan struct{}),
				secondPlan:     make(chan struct{}),
			}
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, wrapped.mvcc, wiringDB)
			usageBefore := q.acct.Usage(lockTenantA)

			var wg sync.WaitGroup
			errs := make([]error, 2)
			firstDone := make(chan struct{})
			for i := range errs {
				svc := newQuotaMVCCService(gate, q.acct, lockTenantA, wrapped.limit)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if i == 0 {
						defer close(firstDone)
					}
					req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
					_, errs[i] = svc.RestoreToRevision(context.Background(), req)
				}()
				if i == 0 {
					// The first restore is planned and waiting to apply
					// before the second starts.
					select {
					case <-gate.firstApply:
					case <-firstDone: // an error it ended on is reported below
					case <-time.After(lockTestDeadline):
						t.Fatal("the first restore never came to apply")
					}
				}
			}
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("restore %d = %v", i, err)
				}
			}
			q.store(t, lockTenantA, lockHolderA).assertPages(t, 0x41, 0x42, 0x43, 0x44)

			storedAfter := sqliteStoredBytes(t, wrapped.mvcc, wiringDB)
			if got, want := q.acct.Usage(lockTenantA)-usageBefore, storedAfter-storedBefore; got != want {
				t.Fatalf("two restores moved usage by %d, want the net stored delta %d", got, want)
			}
		})
	}
}
