// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cert

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// homeWatchingResolver is a homeRoutingResolver whose tenant home groups
// each announce their changes on their own watch service, as a real home
// Raft group's hub does.
type homeWatchingResolver struct {
	*homeRoutingResolver
	homeWatch *fakeWatchService
	watchErr  error
}

func (r *homeWatchingResolver) HomeWatch(context.Context, string) (tenant.HomeWatcher, error) {
	if r.watchErr != nil {
		return nil, r.watchErr
	}
	return r.homeWatch, nil
}

func newHomeWatchedProvider(t *testing.T) (*DefaultCertProvider, *mockKVStore, *fakeWatchService, *fakeWatchService) {
	t.Helper()
	sysWatch := newFakeWatchService()
	p, _, _ := newTestProvider(WithWatchService(sysWatch))
	base, home := newHomeRoutingResolver()
	homeWatch := newFakeWatchService()
	p.SetStoreResolver(&homeWatchingResolver{homeRoutingResolver: base, homeWatch: homeWatch})
	return p, home, sysWatch, homeWatch
}

// A homed tenant's Key B records are deleted from its home store, whose
// watch hub is not the system one: the provider must see that delete on the
// home group's own watch and drop its cached CA, so the next issuance
// establishes a fresh one instead of signing with the deleted key until the
// revalidation TTL runs out.
func TestHomeWatch_HomeDeleteEvictsTheCachedCA(t *testing.T) {
	p, home, sysWatch, homeWatch := newHomeWatchedProvider(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if _, err := p.WatchForDeletions(ctx); err != nil {
		t.Fatalf("WatchForDeletions: %v", err)
	}

	_, firstLeaf := issueFor(t, p, homedTenant)
	original, err := p.tenantCACert(ctx, homedTenant)
	if err != nil {
		t.Fatalf("tenantCACert (before delete): %v", err)
	}
	if err := firstLeaf.CheckSignatureFrom(original); err != nil {
		t.Fatalf("first leaf does not verify against the tenant CA: %v", err)
	}

	for _, suffix := range []string{materialRecordSuffix, certRecordSuffix} {
		if err := home.Delete(ctx, prefixCertCA+homedTenant+suffix); err != nil {
			t.Fatalf("Delete(%s): %v", suffix, err)
		}
	}
	homeWatch.watcherFor(t, prefixCertCA+homedTenant+"/").
		deliver(t, watch.EventDelete, prefixCertCA+homedTenant+materialRecordSuffix)

	pollUntil(t, func() bool {
		p.mu.RLock()
		defer p.mu.RUnlock()
		_, cached := p.perTenant[homedTenant]
		return !cached
	})

	_, secondLeaf := issueFor(t, p, homedTenant)
	fresh, err := p.tenantCACert(ctx, homedTenant)
	if err != nil {
		t.Fatalf("tenantCACert (after delete): %v", err)
	}
	if fresh.Equal(original) {
		t.Fatal("the tenant CA is unchanged after its home records were deleted")
	}
	if err := secondLeaf.CheckSignatureFrom(fresh); err != nil {
		t.Fatalf("second leaf does not verify against the fresh CA: %v", err)
	}
	if secondLeaf.CheckSignatureFrom(original) == nil {
		t.Fatal("second leaf was signed by the deleted CA")
	}
	// The home records never pass through the system hub.
	sysWatch.mu.Lock()
	_, sysHasHomePrefix := sysWatch.watchers[prefixCertCA+homedTenant+"/"]
	sysWatch.mu.Unlock()
	if sysHasHomePrefix {
		t.Fatal("the home tenant's records were watched on the system hub")
	}
}

// One watch runs per home tenant however often its entry is rebuilt, and a
// home watch that ends while the provider still runs drops the cached entry
// so the next resolution re-reads the store and watches again.
func TestHomeWatch_EndedWatchDropsTheEntryAndReopens(t *testing.T) {
	p, _, _, homeWatch := newHomeWatchedProvider(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if _, err := p.WatchForDeletions(ctx); err != nil {
		t.Fatalf("WatchForDeletions: %v", err)
	}

	issueFor(t, p, homedTenant)
	issueFor(t, p, homedTenant)
	if n := len(homeWatch.callTimes()); n != 1 {
		t.Fatalf("home WatchPrefix calls = %d, want 1", n)
	}

	homeWatch.watcherFor(t, prefixCertCA+homedTenant+"/").closeEvents()
	pollUntil(t, func() bool {
		p.mu.RLock()
		defer p.mu.RUnlock()
		_, cached := p.perTenant[homedTenant]
		_, watching := p.homeWatches[homedTenant]
		return !cached && !watching
	})

	issueFor(t, p, homedTenant)
	if n := len(homeWatch.callTimes()); n != 2 {
		t.Fatalf("home WatchPrefix calls after the watch ended = %d, want 2", n)
	}
}

// A home group that cannot hand out a watch leaves the tenant served: the
// entry is cached and ages out by perTenantRevalidateTTL, and the next
// resolution tries the watch again.
func TestHomeWatch_UnavailableWatchStillServes(t *testing.T) {
	sysWatch := newFakeWatchService()
	p, _, _ := newTestProvider(WithWatchService(sysWatch))
	base, _ := newHomeRoutingResolver()
	r := &homeWatchingResolver{homeRoutingResolver: base, homeWatch: newFakeWatchService(), watchErr: errors.New("home group unreachable")}
	p.SetStoreResolver(r)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if _, err := p.WatchForDeletions(ctx); err != nil {
		t.Fatalf("WatchForDeletions: %v", err)
	}

	issueFor(t, p, homedTenant)
	p.mu.RLock()
	_, watching := p.homeWatches[homedTenant]
	p.mu.RUnlock()
	if watching {
		t.Fatal("a failed home watch is recorded as running")
	}

	homeWatch := r.homeWatch
	r.watchErr = nil
	p.evictTenant(homedTenant)
	issueFor(t, p, homedTenant)
	homeWatch.watcherFor(t, prefixCertCA+homedTenant+"/")
}

// Before WatchForDeletions runs there is no context to watch under, so a
// home tenant resolves without a watch.
func TestHomeWatch_NotStartedBeforeWatchForDeletions(t *testing.T) {
	p, _, _, homeWatch := newHomeWatchedProvider(t)
	issueFor(t, p, homedTenant)
	if n := len(homeWatch.callTimes()); n != 0 {
		t.Fatalf("home WatchPrefix calls = %d, want 0", n)
	}
}
