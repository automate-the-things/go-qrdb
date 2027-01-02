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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// These tests restore over the real MVCC engine, whose reads decide which
// revisions a compacted store still answers.

const (
	restoreNamespace = "acme/app/"
	restoreKey       = restoreNamespace + "k"
)

// restoreScopes is the two scopes a restore of restoreKey can name.
var restoreScopes = map[string]func(*service.RestoreRevisionRequest){
	"prefix": func(r *service.RestoreRevisionRequest) { r.Prefix = restoreNamespace },
	"keys":   func(r *service.RestoreRevisionRequest) { r.Keys = []string{restoreKey} },
}

// engineOver opens an MVCC engine over stg and a service that proposes to it.
func engineOver(t *testing.T, stg storage.Storage, index uint64) (service.MVCCKVServicer, *engineHost) {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	host := &engineHost{eng: eng, index: index}
	return service.NewMVCCKVService(host, 1), host
}

// putAt writes value to key and returns the revision it was written at.
func putAt(t *testing.T, svc service.MVCCKVServicer, key, value string) int64 {
	t.Helper()
	if err := svc.Put(context.Background(), key, []byte(value)); err != nil {
		t.Fatalf("Put(%s): %v", key, err)
	}
	rev, err := svc.CurrentRevision(context.Background())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	return rev
}

// requireValue asserts key's current value.
func requireValue(t *testing.T, svc service.MVCCKVServicer, key, want string) {
	t.Helper()
	got, err := svc.Get(context.Background(), key)
	if err != nil || string(got) != want {
		t.Fatalf("Get(%s) = %q, %v; want %q", key, got, err, want)
	}
}

// requireRestoreRefused asserts a restore to rev in every scope is refused as
// compacted at floor and proposes nothing.
func requireRestoreRefused(t *testing.T, svc service.MVCCKVServicer, host *engineHost, rev, floor int64) {
	t.Helper()
	for scope, set := range restoreScopes {
		for _, force := range []bool{false, true} {
			req := &service.RestoreRevisionRequest{Revision: rev, Force: force}
			set(req)
			before := host.proposals
			result, err := svc.RestoreToRevision(context.Background(), req)
			var compacted *service.RevisionCompactedError
			if !errors.As(err, &compacted) || compacted.Requested != rev || compacted.Compacted != floor {
				t.Fatalf("%s restore to %d = %+v, %v; want it refused as compacted at %d", scope, rev, result, err, floor)
			}
			if host.proposals != before {
				t.Fatalf("a refused %s restore proposed %d commands", scope, host.proposals-before)
			}
		}
	}
}

// TestRestoreToRevision_AtTheFloorWritesTheValueBack: a restore to the
// compaction floor returns a key changed after it to its value there, in both
// scopes, also when the change was a delete.
func TestRestoreToRevision_AtTheFloorWritesTheValueBack(t *testing.T) {
	ctx := context.Background()
	changes := map[string]struct {
		change func(*testing.T, service.MVCCKVServicer)
		action service.RestoreAction
	}{
		"updated": {func(t *testing.T, svc service.MVCCKVServicer) { putAt(t, svc, restoreKey, "after") }, service.RestoreActionRevert},
		"deleted": {func(t *testing.T, svc service.MVCCKVServicer) {
			if err := svc.Delete(ctx, restoreKey); err != nil {
				t.Fatalf("Delete: %v", err)
			}
		}, service.RestoreActionRecreate},
	}
	for name, c := range changes {
		for scope, set := range restoreScopes {
			t.Run(name+"/"+scope, func(t *testing.T) {
				stg := memory.NewStorage()
				t.Cleanup(func() { _ = stg.Close() })
				svc, _ := engineOver(t, stg, 0)
				putAt(t, svc, restoreKey, "older")
				floor := putAt(t, svc, restoreKey, "at the floor")
				c.change(t, svc)
				if err := svc.(service.PrefixCompactor).CompactPrefix(ctx, restoreNamespace, floor); err != nil {
					t.Fatalf("CompactPrefix(%d): %v", floor, err)
				}

				req := &service.RestoreRevisionRequest{Revision: floor}
				set(req)
				result, err := svc.RestoreToRevision(ctx, req)
				if err != nil {
					t.Fatalf("restore to the floor %d: %v", floor, err)
				}
				if result.Applied != 1 || len(result.Changes) != 1 || result.Changes[0].Key != restoreKey || result.Changes[0].Action != c.action {
					t.Fatalf("restore to the floor = %+v, want one applied %s of %s", result, c.action, restoreKey)
				}
				requireValue(t, svc, restoreKey, "at the floor")
			})
		}
	}
}

// TestRestoreToRevision_BelowTheFloorIsRefused: a restore to a revision below
// the compaction floor is refused and writes nothing, in both scopes.
func TestRestoreToRevision_BelowTheFloorIsRefused(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	svc, host := engineOver(t, stg, 0)
	below := putAt(t, svc, restoreKey, "below")
	floor := putAt(t, svc, restoreKey, "at the floor")
	putAt(t, svc, restoreKey, "now")
	if err := svc.(service.PrefixCompactor).CompactPrefix(context.Background(), restoreNamespace, floor); err != nil {
		t.Fatalf("CompactPrefix(%d): %v", floor, err)
	}

	requireRestoreRefused(t, svc, host, below, floor)
	requireValue(t, svc, restoreKey, "now")
}

// TestRestoreToRevision_AtAFloorWithoutTheStateIsRefused: a store compacted
// by v0.10.0-alpha, which kept only a key's newest entry, does not hold the
// key's value at the floor. A restore to that floor is refused, and the key
// keeps its value: it is not taken for one created after the floor.
func TestRestoreToRevision_AtAFloorWithoutTheStateIsRefused(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	svc, host := engineOver(t, stg, 0)
	lost := putAt(t, svc, restoreKey, "lost")
	floor := putAt(t, svc, restoreNamespace+"other", "o")
	putAt(t, svc, restoreKey, "now")

	for _, key := range [][]byte{
		mvcc.EncodeDataKey([]byte(restoreKey), lost),
		mvcc.EncodeRevIndexKey(lost, []byte(restoreKey)),
		mvcc.EncodeRevIndexKey(floor, []byte(restoreNamespace+"other")),
	} {
		if err := stg.Delete(key); err != nil {
			t.Fatalf("delete an entry: %v", err)
		}
	}
	if err := stg.Set(mvcc.CompactionFloorKey([]byte(restoreNamespace)), mvcc.EncodeRevision(floor)); err != nil {
		t.Fatalf("set the floor: %v", err)
	}

	reopened, host := engineOver(t, stg, host.index)
	requireRestoreRefused(t, reopened, host, floor, floor)
	requireValue(t, reopened, restoreKey, "now")
}
