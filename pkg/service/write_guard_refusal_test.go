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

package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// mustConditionGuard returns a guard that is not a drop fence: key must hold
// value.
func mustConditionGuard(t *testing.T, key, value string) WriteGuard {
	t.Helper()
	g, err := NewWriteGuard(Compare{Key: []byte(key), Target: CompareValue, Result: CompareEqual, Value: []byte(value)})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	return g
}

// conditionContexts returns the contexts whose writes carry a guard other
// than a drop fence: alone, and beside a drop fence attached before or after.
func conditionContexts(t *testing.T) map[string]context.Context {
	t.Helper()
	condition, fence := mustConditionGuard(t, "writer", "1"), mustDropFenceGuard(t, "acme", "orders")
	ctx := context.Background()
	return map[string]context.Context{
		"alone":        WithWriteGuard(ctx, condition),
		"after fence":  WithWriteGuard(WithWriteGuard(ctx, fence), condition),
		"before fence": WithWriteGuard(WithWriteGuard(ctx, condition), fence),
	}
}

// assertProvenRefusal fails unless err proves that nothing was stored.
func assertProvenRefusal(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrNotStored) {
		t.Errorf("error %v (%T) is not marked ErrNotStored", err, err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("error %v (%T) says the outcome is unknown; nothing was proposed", err, err)
	}
}

// While the group's gate has not enabled guarded writes, a write whose guard
// is not a drop fence is refused, naming the feature, and nothing is proposed.
func TestPropose_FeatureOffRefusesAConditionOnEveryVerb(t *testing.T) {
	for where, ctx := range conditionContexts(t) {
		inner, cmds := recordingHost(sm.Result{})
		host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{}}
		calls := map[string]func() error{
			"batch": func() error {
				_, err := NewBatchService(host, 1).Execute(ctx, []Op{{Type: OpPut, Key: []byte("k"), Value: []byte("v")}})
				return err
			},
		}
		for verb, call := range writeVerbs {
			calls[verb] = func() error { return call(ctx, NewKVService(host, 1)) }
		}
		for verb, call := range calls {
			t.Run(where+"/"+verb, func(t *testing.T) {
				err := call()
				var inactive *featuregate.NotActivatedError
				if !errors.As(err, &inactive) || !slices.Equal(inactive.Missing, []feature.Feature{featuregate.GuardedWrites}) {
					t.Fatalf("error = %v (%T), want *featuregate.NotActivatedError naming guarded-writes", err, err)
				}
				var cause *feature.NotActiveError
				if !errors.As(err, &cause) || cause.ShardID != 1 {
					t.Errorf("error = %v, want a *feature.NotActiveError for shard 1 as its cause", err)
				}
				assertProvenRefusal(t, err)
			})
		}
		if len(*cmds) != 0 {
			t.Errorf("%s: %d refused writes were proposed", where, len(*cmds))
		}
	}
}

// In WAL-durable mode the caller is answered before the state machine has
// evaluated a guard, so a condition is refused there; the modes that wait for
// the result carry it.
func TestProposeWithMode_OnlyWALDurableRefusesACondition(t *testing.T) {
	for where, ctx := range conditionContexts(t) {
		for _, mode := range []writemode.Mode{writemode.Sync, writemode.Batched, writemode.WALDurable} {
			host, cmds := recordingHost(sm.Result{})
			host.syncReadFn = guardsHold(t, WriteGuardFrom(ctx))
			kv := NewKVService(host, 1)
			calls := map[string]func() error{
				"put":    func() error { return kv.PutWithMode(ctx, "k", []byte("v"), mode) },
				"delete": func() error { return kv.DeleteWithMode(ctx, "k", mode) },
				"batch": func() error {
					_, err := NewBatchService(host, 1).ExecuteWithMode(ctx, []Op{{Type: OpDelete, Key: []byte("k")}}, mode)
					return err
				},
			}
			for verb, call := range calls {
				t.Run(where+"/"+mode.String()+"/"+verb, func(t *testing.T) {
					*cmds = nil
					err := call()
					if mode != writemode.WALDurable {
						if err != nil || len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
							t.Fatalf("error %v, proposed %x, want one OpGuarded command", err, *cmds)
						}
						return
					}
					var unsupported *CapabilityUnsupportedError
					if !errors.As(err, &unsupported) {
						t.Fatalf("error = %v (%T), want *CapabilityUnsupportedError", err, err)
					}
					assertProvenRefusal(t, err)
					if len(*cmds) != 0 {
						t.Fatalf("a refused write was proposed: %x", *cmds)
					}
				})
			}
		}
	}
}

// A drop fence alone is carried in WAL-durable mode as it always was.
func TestProposeWithMode_WALDurableCarriesADropFence(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))
	host.syncReadFn = guardsHold(t, WriteGuardFrom(ctx))
	if err := NewKVService(host, 1).PutWithMode(ctx, "k", []byte("v"), writemode.WALDurable); err != nil {
		t.Fatalf("PutWithMode: %v", err)
	}
	if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
		t.Fatalf("proposed %x, want one OpGuarded command", *cmds)
	}
}

// A plain backend has no command to carry a guard: every mutating method
// refuses a condition and leaves the store as it was, and a drop fence alone
// is no reason to refuse.
func TestBackendKVService_RefusesAConditionOnEveryVerb(t *testing.T) {
	seeded := func(t *testing.T, dropCheck func() error) *BackendKVService {
		t.Helper()
		store := memorystorage.NewStorage()
		t.Cleanup(func() { _ = store.Close() })
		backend := database.NewStandaloneBackend(store)
		for _, key := range []string{"k", EntityKey("user", "1")} {
			if err := backend.Put(context.Background(), []byte(key), []byte("old")); err != nil {
				t.Fatalf("seed %s: %v", key, err)
			}
		}
		return NewNamedBackendKVService("orders", backend, dropCheck)
	}
	alive := func() error { return nil }
	verbs := map[string]func(context.Context, *BackendKVService) error{
		"DeleteRange": func(ctx context.Context, s *BackendKVService) error {
			return s.DeleteRange(ctx, []byte("a"), []byte("z"))
		},
		"PutIfAbsent of a new key": func(ctx context.Context, s *BackendKVService) error {
			_, err := s.PutIfAbsent(ctx, "new", []byte("v"))
			return err
		},
	}
	for name, call := range writeVerbs {
		verbs[name] = func(ctx context.Context, s *BackendKVService) error { return call(ctx, s) }
	}
	for verb, call := range verbs {
		for where, ctx := range conditionContexts(t) {
			t.Run(verb+"/condition "+where, func(t *testing.T) {
				svc := seeded(t, alive)
				err := call(ctx, svc)
				var unsupported *CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Fatalf("error = %v (%T), want *CapabilityUnsupportedError", err, err)
				}
				assertProvenRefusal(t, err)
				got, err := svc.Scan(context.Background(), "")
				if err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if len(got) != 2 || string(got["k"]) != "old" || string(got[EntityKey("user", "1")]) != "old" {
					t.Fatalf("a refused write changed the store: %q", got)
				}
			})
			t.Run(verb+"/dropped database "+where, func(t *testing.T) {
				svc := seeded(t, func() error { return &database.DroppingError{Name: "orders"} })
				var dropping *database.DroppingError
				if err := call(ctx, svc); !errors.As(err, &dropping) {
					t.Fatalf("error = %v (%T), want *database.DroppingError", err, err)
				}
			})
		}
		t.Run(verb+"/drop fence", func(t *testing.T) {
			ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))
			if err := call(ctx, seeded(t, alive)); err != nil {
				t.Fatalf("a write with only a drop fence was refused: %v", err)
			}
		})
	}
}

// The drop fence is evaluated before any other compare, whichever guard was
// attached first, so a dropped database answers as dropped.
func TestWithWriteGuard_DropFenceIsEvaluatedFirst(t *testing.T) {
	for _, where := range []string{"after fence", "before fence"} {
		t.Run(where, func(t *testing.T) {
			host, cmds := recordingHost(sm.Result{})
			ctx := conditionContexts(t)[where]
			host.syncReadFn = guardsHold(t, WriteGuardFrom(ctx))
			if err := NewKVService(host, 1).Put(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
				t.Fatalf("proposed %x, want one OpGuarded command", *cmds)
			}
			// Neither compare holds on an empty store.
			_, refusal, err := protocol.OpenGuarded((*cmds)[0][1:], func([]byte) ([]byte, error) { return nil, nil })
			if err != nil {
				t.Fatalf("OpenGuarded: %v", err)
			}
			var dropping *database.DroppingError
			if err := checkResultError(sm.Result{Data: refusal}); !errors.As(err, &dropping) {
				t.Fatalf("error = %v (%T), want *database.DroppingError", err, err)
			}
		})
	}
}

// The mark that lets a drop fence be left off a write survives only a merge
// of drop fences: the same compare attached as a condition is a condition.
func TestWithWriteGuard_FenceMarkIsLostToACondition(t *testing.T) {
	fence := mustDropFenceGuard(t, "acme", "orders")
	sameCompare := WriteGuard{compares: fence.compares}
	ctx := WithWriteGuard(context.Background(), fence)

	if got := WithWriteGuard(ctx, fence); got != ctx {
		t.Error("attaching the same drop fence twice made a new context")
	}
	if g := WriteGuardFrom(WithWriteGuard(ctx, mustDropFenceGuard(t, "acme", "other"))); !g.fenceOnly || len(g.compares) != 2 {
		t.Errorf("two drop fences merged to %+v, want both compares and still a drop fence", g)
	}
	if g := WriteGuardFrom(WithWriteGuard(ctx, sameCompare)); g.fenceOnly || len(g.compares) != 1 {
		t.Errorf("a condition equal to the fence merged to %+v, want one compare that must be enforced", g)
	}
	strict := WithWriteGuard(context.Background(), sameCompare)
	if g := WriteGuardFrom(WithWriteGuard(strict, fence)); g.fenceOnly {
		t.Error("attaching a drop fence made a condition droppable")
	}
	if fence.Equal(sameCompare) || !fence.Equal(mustDropFenceGuard(t, "acme", "orders")) {
		t.Error("Equal must tell a drop fence from the same compare as a condition, and match equal fences")
	}
	if g := fence.merge(WriteGuard{}); !g.Equal(fence) {
		t.Errorf("merging the zero guard changed %+v to %+v", fence, g)
	}
}

// Only a condition that did not hold is "not applied". A storage fault and a
// failed proposal leave the outcome open and must not match.
func TestErrNotApplied_MatchesTheRefusalAndNoFault(t *testing.T) {
	ctx := WithWriteGuard(context.Background(), mustConditionGuard(t, "writer", "1"))
	// The guard holds when it is read before the proposal, so each outcome
	// below is the proposal's own.
	holds := guardsHold(t, WriteGuardFrom(ctx))
	refusing, _ := recordingHost(sm.Result{Data: protocol.EncodeGuardRefusal([]byte("writer"))})
	refusing.syncReadFn = holds
	err := NewKVService(refusing, 1).Put(ctx, "k", []byte("v"))
	var refused *WriteGuardRefusedError
	if !errors.As(err, &refused) || refused.Key != "writer" {
		t.Fatalf("error = %v (%T), want *WriteGuardRefusedError for writer", err, err)
	}
	if !errors.Is(err, kvstore.ErrNotApplied) || !errors.Is(err, ErrNotStored) {
		t.Errorf("error %v must match kvstore.ErrNotApplied and ErrNotStored", err)
	}

	fault := errors.New("pebble: write batch failed")
	readFault := &protocol.GuardReadError{Key: []byte("writer"), Err: fault}
	failing := func(err error) *mockHost {
		host := proposeFailureHost(err)
		host.syncReadFn = holds
		return host
	}
	for name, err := range map[string]error{
		"guard read fault": NewKVService(failing(readFault), 1).Put(ctx, "k", []byte("v")),
		"failed proposal":  NewKVService(failing(fault), 1).Put(ctx, "k", []byte("v")),
		"backend fault":    NewBackendKVService(&storageFailureBackend{err: fault}).Put(context.Background(), "k", []byte("v")),
	} {
		if !errors.Is(err, fault) {
			t.Errorf("%s: error = %v, want the fault", name, err)
		}
		if errors.Is(err, kvstore.ErrNotApplied) || errors.Is(err, ErrNotStored) {
			t.Errorf("%s: error %v claims the write was not applied", name, err)
		}
	}
}

// A proposal that may have been applied stays outcome-unknown even when the
// error under it carries the not-stored marker.
func TestTranslateProposeError_MaybeAppliedIsNeverProvenNotStored(t *testing.T) {
	err := translateProposeError(&quicraft.MaybeAppliedError{Err: markNotStored(errors.New("refused"))})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("error %v (%T) is not marked ErrOutcomeUnknown", err, err)
	}
}
