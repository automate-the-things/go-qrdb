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

package main

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// TestRequireGuardedBatch_PassesOnEveryRegisteredSMType is the daemon half of
// go-qrdb#136: the boot-time guarded-batch probe go-qrdb#555 added runs
// against every --raft-sm-type the daemon can resolve — the REAL state machine behind
// the daemon's own guarded adapter, not a transaction double — and every one
// of them passes it, so no sm_type is refused at start.
func TestRequireGuardedBatch_PassesOnEveryRegisteredSMType(t *testing.T) {
	ctx := context.Background()
	for _, name := range statemachine.Names() {
		t.Run(name, func(t *testing.T) {
			desc, err := statemachine.Describe(name)
			if err != nil {
				t.Fatal(err)
			}
			sc := statemachine.StorageConfig{}
			if desc.StorageGeneric {
				sc = statemachine.StorageConfig{Root: t.TempDir(), Kind: "memory"}
			}
			createFn, err := resolveCreateFunc(name, "", sc)
			if err != nil {
				t.Fatalf("resolveCreateFunc: %v", err)
			}
			machine := createFn(1, 1)
			if d, ok := machine.(sm.DiskStateMachine); ok {
				if _, err := d.Open(ctx, t.TempDir(), nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
			}
			adapterSM := machine.(backend.SMAdapter)
			t.Cleanup(func() { _ = adapterSM.Close(ctx) })

			host := backend.NewLocalBackend(adapterSM)
			store, err := newGuardedKVServiceAdapter(service.NewKVService(host, 0), service.NewTransactionService(host, 0), nil, nil)
			if err != nil {
				t.Fatalf("newGuardedKVServiceAdapter: %v", err)
			}
			if err := requireGuardedBatch(ctx, store.(kvstore.MultiGuardedBatchKVStore)); err != nil {
				t.Fatalf("--raft-sm-type %s is refused at start: %v", name, err)
			}
		})
	}
}
