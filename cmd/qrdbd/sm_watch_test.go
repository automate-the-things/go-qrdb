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

package main

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildSMCreateFunc_EveryTypeFeedsTheNodesHub: what the system shard
// applies reaches the node's watch hub with every sm_type, so the watchers
// the node runs for itself follow it.
func TestBuildSMCreateFunc_EveryTypeFeedsTheNodesHub(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc", "memory", "standard", "concurrent", "highperf", "fast", "disk"} {
		t.Run(smType, func(t *testing.T) {
			ctx := context.Background()
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			f := &startFlags{smType: smType, dataDir: t.TempDir()}
			createFn, err := buildSMCreateFunc(f, atrest.New(nil), lease.NewLessor(), hub)
			if err != nil {
				t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
			}
			machine, ok := createFn(1, 1).(backend.SMAdapter)
			if !ok {
				t.Fatalf("the state machine %s is not a backend.SMAdapter", smType)
			}
			if onDisk, ok := machine.(interface {
				Open(context.Context, string, <-chan struct{}) (uint64, error)
			}); ok {
				if _, err := onDisk.Open(ctx, t.TempDir(), nil); err != nil {
					t.Fatalf("open: %v", err)
				}
			}
			t.Cleanup(func() { _ = machine.Close(ctx) })
			w, err := hub.WatchPrefix(ctx, "watched/")
			if err != nil {
				t.Fatalf("WatchPrefix: %v", err)
			}
			host := backend.NewLocalBackend(machine)
			t.Cleanup(func() { _ = host.Close() })
			if err := service.NewKVService(host, 1).Put(ctx, "watched/key", []byte("v")); err != nil {
				t.Fatalf("put: %v", err)
			}
			select {
			case got := <-w.Events():
				if len(got.Events) != 1 || string(got.Events[0].Kv.Key) != "watched/key" || string(got.Events[0].Kv.Value) != "v" {
					t.Fatalf("the hub delivered %+v, want the put of watched/key", got)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the hub delivered nothing for an applied put")
			}
		})
	}
}
