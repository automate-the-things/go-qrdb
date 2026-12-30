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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// The state machine enforces a condition in every write mode: a write whose
// condition holds is stored, and one whose condition does not is refused and
// leaves the store as it was.
func TestWithMode_ConditionIsEnforcedByTheStateMachine(t *testing.T) {
	for _, mode := range []writemode.Mode{writemode.Sync, writemode.WALDurable, writemode.Batched} {
		t.Run(mode.String(), func(t *testing.T) {
			eng, err := engine.NewMVCCEngine(memory.NewStorage())
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			host := backend.NewLocalBackend(eng)
			t.Cleanup(func() { _ = host.Close() })
			kv := service.NewKVService(host, 1)
			ctx := context.Background()
			if err := kv.Put(ctx, "writer", []byte("1")); err != nil {
				t.Fatalf("seed: %v", err)
			}
			writerIs := func(value string) context.Context {
				guard, err := service.NewWriteGuard(service.Compare{
					Key: []byte("writer"), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte(value),
				})
				if err != nil {
					t.Fatalf("NewWriteGuard: %v", err)
				}
				return service.WithWriteGuard(ctx, guard)
			}

			if err := kv.PutWithMode(writerIs("1"), "k", []byte("stored"), mode); err != nil {
				t.Fatalf("put under a condition that holds: %v", err)
			}
			for verb, err := range map[string]error{
				"put":    kv.PutWithMode(writerIs("2"), "k", []byte("lost"), mode),
				"delete": kv.DeleteWithMode(writerIs("2"), "k", mode),
			} {
				var refused *service.WriteGuardRefusedError
				if !errors.As(err, &refused) || refused.Key != "writer" {
					t.Errorf("%s under a condition that does not hold = %v (%T), want *WriteGuardRefusedError for writer", verb, err, err)
				}
			}
			if got, err := kv.Get(ctx, "k"); err != nil || string(got) != "stored" {
				t.Errorf("k = %q, %v; want the first write's value", got, err)
			}
		})
	}
}
