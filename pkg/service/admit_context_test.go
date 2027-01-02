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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// ledgerCheckKV has VectorEngine decided activated, and TenantUndo from the
// first list of the told records on, so an admission checks the ledger twice.
// Candidate 4 was told of both. The list of the told records number hold
// blocks until its context ends.
type ledgerCheckKV struct {
	noActivations
	hold int

	mu   sync.Mutex
	told int
}

func (k *ledgerCheckKV) toldLists() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.told
}

func (k *ledgerCheckKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	switch prefix {
	case featuregate.DecisionPrefix:
		keys := []string{prefix + string(featuregate.VectorEngine)}
		if k.toldLists() > 0 {
			keys = append(keys, prefix+string(featuregate.TenantUndo))
		}
		return keys, ctx.Err()
	case featuregate.ToldPrefix:
		k.mu.Lock()
		k.told++
		held := k.told == k.hold
		k.mu.Unlock()
		if held {
			<-ctx.Done()
		}
		return []string{
			prefix + string(featuregate.VectorEngine) + "/4",
			prefix + string(featuregate.TenantUndo) + "/4",
		}, ctx.Err()
	}
	return nil, ctx.Err()
}

func (k *ledgerCheckKV) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := json.Marshal(featuregate.DecisionRecord{
		Feature:   feature.Feature(key[len(featuregate.DecisionPrefix):]),
		State:     featuregate.DecisionActivated,
		ReplicaID: 1,
	})
	return value, errors.Join(err, ctx.Err())
}

// ledgerCheckHost is a bindingHost whose gate admits candidate n4 through kv.
func ledgerCheckHost(t *testing.T, kv featuregate.ActivationKV) *bindingHost {
	t.Helper()
	h := newBindingHost(t, cluster.Member{
		NodeID: 4, Address: "n4:1", ReleaseVersion: "0.59.0-alpha", Features: featuregate.SupportedNames(),
	})
	gate, err := featuregate.New(featuregate.Config{
		Self:          featuregate.Self{ReplicaID: 1},
		SystemShardID: bindingSystemShard,
		Members:       h,
	})
	if err != nil {
		t.Fatalf("featuregate.New: %v", err)
	}
	t.Cleanup(func() { _ = gate.Close() })
	if err := gate.StartAdmission(context.Background(), kv, h.adverts); err != nil {
		t.Fatalf("StartAdmission: %v", err)
	}
	h.gate = gate
	return h
}

// TestAdminService_AddEndsWithItsContextDuringTheLedgerCheck: a member add
// whose context ends while a read of the first or the late ledger check
// blocks returns then, with the context's error, and proposes nothing.
func TestAdminService_AddEndsWithItsContextDuringTheLedgerCheck(t *testing.T) {
	const deadline = 5 * time.Second // what REST gives a member add
	for name, add := range map[string]func(*AdminService, context.Context, uint64, uint64, string, string) error{
		"add":          (*AdminService).AddMember,
		"add-observer": (*AdminService).AddObserverMember,
	} {
		for check, hold := range map[string]int{"first check": 1, "late check": 2} {
			t.Run(name+"/"+check, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					kv := &ledgerCheckKV{hold: hold}
					h := ledgerCheckHost(t, kv)
					ctx, cancel := context.WithTimeout(context.Background(), deadline)
					defer cancel()
					start := time.Now()
					err := add(NewAdminService(h).(*AdminService), ctx, bindingSystemShard, 4, "n4:1", "")
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("add = %v, want the context's error", err)
					}
					if took := time.Since(start); took != deadline {
						t.Errorf("the add returned after %s, want %s", took, deadline)
					}
					if got := kv.toldLists(); got != hold {
						t.Errorf("the told records were listed %d times, want %d", got, hold)
					}
					if len(h.indexes) != 0 || h.member(4) {
						t.Errorf("adds proposed = %v, n4 a member = %t, want none", h.indexes, h.member(4))
					}
				})
			})
		}
	}
}

// TestAdminService_AddPassesBothLedgerChecks: the same add with no read held
// checks the ledger twice in admission and is committed.
func TestAdminService_AddPassesBothLedgerChecks(t *testing.T) {
	kv := &ledgerCheckKV{}
	h := ledgerCheckHost(t, kv)
	if err := NewAdminService(h).AddMember(context.Background(), bindingSystemShard, 4, "n4:1", ""); err != nil {
		t.Fatalf("AddMember = %v, want admitted", err)
	}
	if got := kv.toldLists(); got < 2 || !h.member(4) {
		t.Fatalf("told records listed %d times, n4 a member = %t, want at least 2 lists and a member", got, h.member(4))
	}
}

// boundRaftHost is a RaftHost whose admission lasts until its context ends.
type boundRaftHost struct {
	*fakeRaftHost
	configBoundAdmitter
}

func (boundRaftHost) AdmitReplicaAt(ctx context.Context, _ uint64, _ string) (featuregate.ConfigBinding, error) {
	<-ctx.Done()
	return featuregate.ConfigBinding{}, ctx.Err()
}

// TestAddObserverReplica_AdmissionEndsWithTheCallersContext: a scale-up whose
// context ends during admission returns then and leaves the placement as it was.
func TestAddObserverReplica_AdmissionEndsWithTheCallersContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		host := boundRaftHost{fakeRaftHost: &fakeRaftHost{}}
		store, err := placement.NewStore(newMemPlacementKV())
		if err != nil {
			t.Fatalf("placement.NewStore: %v", err)
		}
		current := transferPlacement()
		if err := store.Put(context.Background(), current); err != nil {
			t.Fatalf("Put: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r := placement.Replica{ReplicaID: 3, NodeID: "node3", RaftAddr: "node3:1", State: placement.ReplicaStateObserver}
		updated, _, placementFailed, err := addObserverReplica(ctx, host, store, nil, nil, current, r, "local", nil)
		if !errors.Is(err, context.DeadlineExceeded) || placementFailed || updated != current {
			t.Fatalf("addObserverReplica = %v (placement failed %t), want the context's error", err, placementFailed)
		}
		got, err := store.Get(context.Background(), current.TenantID, current.Database)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replicas) != len(current.Replicas) || len(host.observerCalls) != 0 {
			t.Fatalf("replicas = %v, observers added = %d, want the placement unchanged", got.Replicas, len(host.observerCalls))
		}
	})
}
