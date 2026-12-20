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
			gate := &planGateMVCC{MVCCKVServicer: wrapped.mvcc, secondPlan: make(chan struct{})}
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, wrapped.mvcc, wiringDB)
			usageBefore := q.acct.Usage(lockTenantA)

			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i := range errs {
				svc := newQuotaMVCCService(gate, q.acct, lockTenantA, wrapped.limit)
				wg.Add(1)
				go func() {
					defer wg.Done()
					req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
					_, errs[i] = svc.RestoreToRevision(context.Background(), req)
				}()
				if i == 0 {
					// The first restore is planned and waiting to apply
					// before the second starts.
					deadline := time.Now().Add(5 * time.Second)
					for {
						gate.mu.Lock()
						waiting := gate.applies == 1
						gate.mu.Unlock()
						if waiting || time.Now().After(deadline) {
							break
						}
						time.Sleep(time.Millisecond)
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
