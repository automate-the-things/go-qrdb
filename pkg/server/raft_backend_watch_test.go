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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// shardWatchEnd waits for a watch to end and returns its reason.
func shardWatchEnd(t *testing.T, w watch.Watcher) error {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case _, ok := <-w.Events():
			if !ok {
				return w.Err()
			}
		case <-deadline:
			t.Fatal("the watch did not end")
		}
	}
}

// A watch on a dedicated shard ends when the shard stops, with the reason: the
// seal of its tenant is told apart from any other stop, and another tenant's
// watch goes on until its own shard stops.
func TestRaftBackendFactory_StoppedShardEndsItsWatchesWithTheReason(t *testing.T) {
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })

	ctx := context.Background()
	rootA, tbA := registerVolumeTenant(t, reg, "wa")
	rootB, _ := registerVolumeTenant(t, reg, "wb")
	src.add("wa", "app", 2180, rootA)
	src.add("wb", "app", 2181, rootB)
	src.setDedicated("wa", "app")
	src.setDedicated("wb", "app")
	watches := map[string]watch.Watcher{}
	for _, id := range []string{"wa", "wb"} {
		svcs, err := f.Services(ctx, id, "app")
		if err != nil {
			t.Fatalf("Services(%s): %v", id, err)
		}
		if watches[id], err = svcs.Watch.WatchPrefix(ctx, ""); err != nil {
			t.Fatalf("WatchPrefix(%s): %v", id, err)
		}
	}

	if err := tbA.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := shardWatchEnd(t, watches["wa"]); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("the sealed tenant's watch ended with %v; want tenant.ErrTenantSealed", err)
	}

	svcs, err := f.Services(ctx, "wb", "app")
	if err != nil {
		t.Fatalf("Services(wb) after wa sealed: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put(wb): %v", err)
	}
	select {
	case resp, ok := <-watches["wb"].Events():
		if !ok || len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "k" {
			t.Fatalf("wb's watch received %+v (open %v); want its own put", resp, ok)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("sealing wa silenced wb's watch")
	}

	if err := f.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	err = shardWatchEnd(t, watches["wb"])
	var closed *watch.HubClosedError
	if !errors.As(err, &closed) || errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("wb's watch ended with %v; want *watch.HubClosedError", err)
	}
}
