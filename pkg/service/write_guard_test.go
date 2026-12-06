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

package service

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// recordingHost records every command proposed to it and answers with
// result.
func recordingHost(result sm.Result) (*mockHost, *[][]byte) {
	var cmds [][]byte
	record := func(cmd []byte) { cmds = append(cmds, append([]byte(nil), cmd...)) }
	return &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			record(cmd)
			return result, nil
		},
		proposeWithModeFn: func(_ context.Context, _ uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			record(cmd)
			return result, nil
		},
	}, &cmds
}

func mustDropFenceGuard(t *testing.T, tenantID, db string) WriteGuard {
	t.Helper()
	g, err := DropFenceGuard(tenantID, db, "inc-"+db)
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	return g
}

// guardsHold returns a SyncRead that answers each of guards' compare keys
// with the value the compare expects, so the preflight read before a
// guarded proposal (preflightGuard) finds every guard holding.
func guardsHold(t *testing.T, guards ...WriteGuard) func(context.Context, uint64, interface{}) (interface{}, error) {
	t.Helper()
	values := map[string][]byte{}
	for _, g := range guards {
		for _, frame := range g.compares {
			compares, _, err := protocol.DecodeGuarded(mustWrapFrame(t, frame)[1:])
			if err != nil {
				t.Fatalf("DecodeGuarded: %v", err)
			}
			for _, c := range compares {
				values[string(c.Key)] = c.Value
			}
		}
	}
	return func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		key, _ := query.([]byte)
		if v, ok := values[string(key)]; ok {
			return v, nil
		}
		return nil, nil
	}
}

// mustWrapFrame wraps one encoded compare around a placeholder command.
func mustWrapFrame(t *testing.T, frame []byte) []byte {
	t.Helper()
	cmd, err := WriteGuard{compares: [][]byte{frame}}.wrap([]byte{kv.OpPut, 0, 0})
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	return cmd
}

// The backward-compatibility half of the wire format: a write proposed
// under a context with no guard is byte-for-byte the command it always was.
func TestPropose_WithoutAGuardProposesTheCommandUnchanged(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	svc := NewKVService(host, 1)

	if err := svc.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	want, err := kv.EncodePut([]byte("k"), []byte("v"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	if len(*cmds) != 1 || !bytes.Equal((*cmds)[0], want) {
		t.Fatalf("proposed %x, want the unguarded command %x", *cmds, want)
	}
}

// Under a guarded context the same write is wrapped, and the wrapped inner
// command is exactly the unguarded one.
func TestPropose_WithAGuardWrapsTheCommand(t *testing.T) {
	host, cmds := recordingHost(sm.Result{})
	host.syncReadFn = guardsHold(t, mustDropFenceGuard(t, "acme", "orders"))
	svc := NewKVService(host, 1)
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))

	if err := svc.PutWithMode(ctx, "k", []byte("v"), writemode.Sync); err != nil {
		t.Fatalf("PutWithMode: %v", err)
	}
	if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpGuarded {
		t.Fatalf("proposed %x, want one OpGuarded command", *cmds)
	}
	compares, inner, err := protocol.DecodeGuarded((*cmds)[0][1:])
	if err != nil {
		t.Fatalf("DecodeGuarded: %v", err)
	}
	if len(compares) != 1 || string(compares[0].Key) != DropFenceKey("acme", "orders") {
		t.Fatalf("compares = %+v, want the drop fence of acme/orders", compares)
	}
	want, _ := kv.EncodePut([]byte("k"), []byte("v"))
	if !bytes.Equal(inner, want) {
		t.Fatalf("inner = %x, want %x", inner, want)
	}
}

// A guard refusal from the state machine surfaces as the typed drop error,
// marked as provably not stored, for the database the fence names.
func TestCheckResultError_DropFenceRefusalIsDroppingError(t *testing.T) {
	data := protocol.EncodeGuardRefusal([]byte(DropFenceKey("acme", "orders")))
	host, _ := recordingHost(sm.Result{Data: data})
	svc := NewKVService(host, 1)

	err := svc.Put(context.Background(), "k", []byte("v"))
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) {
		t.Fatalf("error = %v (%T), want *database.DroppingError", err, err)
	}
	if dropping.Name != "orders" || dropping.TenantID != "acme" {
		t.Fatalf("DroppingError = %+v, want acme/orders", dropping)
	}
	if !errors.Is(err, ErrNotStored) {
		t.Fatal("a refused write stored nothing and must match ErrNotStored")
	}
}

// Any other refused guard is reported as itself.
func TestCheckResultError_OtherGuardRefusalIsWriteGuardRefusedError(t *testing.T) {
	err := checkResultError(sm.Result{Data: protocol.EncodeGuardRefusal([]byte("some/key"))})
	var refused *WriteGuardRefusedError
	if !errors.As(err, &refused) || refused.Key != "some/key" {
		t.Fatalf("error = %v (%T), want *WriteGuardRefusedError for some/key", err, err)
	}
	if !errors.Is(err, ErrNotStored) || refused.Error() == "" {
		t.Fatal("WriteGuardRefusedError must match ErrNotStored and describe itself")
	}
}

func TestDropFenceKey_ComposesTheNamespace(t *testing.T) {
	if got := DropFenceKey("acme", "orders"); got != DropFencePrefix+"acme/orders/" {
		t.Fatalf("DropFenceKey = %q", got)
	}
	if got := DropFenceKey("", ""); got != DropFencePrefix+tenant.ComposeNamespace("", "") {
		t.Fatalf("DropFenceKey for the defaults = %q", got)
	}
	if !IsInternalKey(DropFenceKey("acme", "orders")) {
		t.Fatal("the drop fence must live in the internal key space no namespaced view can write")
	}
}

func TestDroppingErrorFor_ParsesOnlyFenceKeys(t *testing.T) {
	tests := []struct {
		key    string
		ok     bool
		tenant string
		db     string
	}{
		{DropFenceKey("acme", "orders"), true, "acme", "orders"},
		{DropFencePrefix + "acme/orders", false, "", ""},
		{DropFencePrefix + "acme/orders/extra", false, "", ""},
		{DropFencePrefix + "/orders/", false, "", ""},
		{DropFencePrefix + "acme//", false, "", ""},
		{DropFencePrefix + "acme", false, "", ""},
		{"acme/orders/", false, "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			got, ok := droppingErrorFor(tt.key)
			if ok != tt.ok {
				t.Fatalf("ok = %v, want %v", ok, tt.ok)
			}
			if ok && (got.TenantID != tt.tenant || got.Name != tt.db) {
				t.Fatalf("DroppingError = %+v", got)
			}
		})
	}
}

func TestNewWriteGuard_ValidatesTargets(t *testing.T) {
	if g, err := NewWriteGuard(); err != nil || !g.IsZero() {
		t.Fatalf("NewWriteGuard() = (%v, %v), want the zero guard", g, err)
	}
	var guardErr *WriteGuardError
	_, err := NewWriteGuard(Compare{Key: []byte("k"), Target: CompareModRevision, ModRevision: 1})
	if !errors.As(err, &guardErr) || !errors.Is(err, ErrNotStored) || guardErr.Error() == "" {
		t.Fatalf("revision target: error = %v, want *WriteGuardError", err)
	}
	if guardErr.Unwrap() == nil {
		t.Fatal("WriteGuardError must wrap the cause")
	}
	if _, err := NewWriteGuard(Compare{Key: []byte("k"), Target: CompareValue, Value: []byte("v")}); err != nil {
		t.Fatalf("value target: %v", err)
	}
}

func TestWithWriteGuard_MergesAndDeduplicates(t *testing.T) {
	a := mustDropFenceGuard(t, "acme", "orders")
	b := mustDropFenceGuard(t, "acme", "billing")
	ctx := context.Background()

	if got := WithWriteGuard(ctx, WriteGuard{}); got != ctx {
		t.Fatal("attaching the zero guard must return ctx unchanged")
	}
	withA := WithWriteGuard(ctx, a)
	if again := WithWriteGuard(withA, a); again != withA {
		t.Fatal("attaching the same guard twice must be idempotent")
	}
	both := WithWriteGuard(withA, b)
	if n := len(WriteGuardFrom(both).compares); n != 2 {
		t.Fatalf("merged guard has %d compares, want 2", n)
	}
	if n := len(WriteGuardFrom(withA).compares); n != 1 {
		t.Fatalf("merging must not mutate the outer context's guard (it has %d compares)", n)
	}
	if !WriteGuardFrom(ctx).IsZero() {
		t.Fatal("a context with no guard must report the zero guard")
	}
}

func TestGuardCommand_RefusesWhatCannotBeWrapped(t *testing.T) {
	ctx := WithWriteGuard(context.Background(), mustDropFenceGuard(t, "acme", "orders"))
	var guardErr *WriteGuardError
	if _, err := guardCommand(ctx, nil, 1, nil); !errors.As(err, &guardErr) {
		t.Fatalf("empty command: error = %v, want *WriteGuardError", err)
	}
	guarded, err := guardCommand(ctx, nil, 1, []byte{kv.OpPut, 0, 0})
	if err != nil {
		t.Fatalf("guardCommand: %v", err)
	}
	if _, err := guardCommand(ctx, nil, 1, guarded); !errors.As(err, &guardErr) {
		t.Fatalf("already-guarded command: error = %v, want *WriteGuardError", err)
	}

	host, cmds := recordingHost(sm.Result{})
	if _, err := propose(ctx, host, 1, nil); !errors.As(err, &guardErr) {
		t.Fatalf("propose of an unwrappable command: error = %v", err)
	}
	if _, err := proposeWithMode(ctx, host, 1, nil, writemode.Sync); !errors.As(err, &guardErr) {
		t.Fatalf("proposeWithMode of an unwrappable command: error = %v", err)
	}
	if len(*cmds) != 0 {
		t.Fatal("nothing may be proposed when the guard cannot be applied: that would be a fail-open")
	}
}

// TestGuardCommand_GuardedWriteCheckMergesItsGuard: a guarded write check
// runs before the proposal; its error refuses the write, and the guard it
// returns is wrapped beside the context's own. With guarded writes off the
// command goes unguarded. A refusal of its guard is reported as the error
// the refusal mapper names.
func TestGuardCommand_GuardedWriteCheckMergesItsGuard(t *testing.T) {
	cmd := []byte{kv.OpPut, 0, 0}
	fence := mustDropFenceGuard(t, "acme", "orders")
	epoch, err := NewWriteGuard(Compare{Key: []byte("__sys:isolation-epoch/acme"), Target: CompareValue, Result: CompareEqual, Value: []byte("e1")})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	base := WithWriteGuard(context.Background(), fence)

	refusal := errors.New("isolation policy unreadable")
	refused := WithGuardedWriteCheck(base, func(context.Context) (WriteGuard, error) { return WriteGuard{}, refusal })
	host, cmds := recordingHost(sm.Result{})
	if _, err := propose(refused, host, 1, cmd); !errors.Is(err, refusal) {
		t.Fatalf("propose with a failing guarded check: error = %v, want %v", err, refusal)
	}
	if len(*cmds) != 0 {
		t.Fatal("a write whose guarded check failed was proposed")
	}

	ctx := WithGuardedWriteCheck(base, func(context.Context) (WriteGuard, error) { return epoch, nil })
	got, err := guardCommand(ctx, nil, 1, cmd)
	if err != nil {
		t.Fatalf("guardCommand: %v", err)
	}
	want, err := fence.merge(epoch).wrap(cmd)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("the guarded check's guard was not wrapped beside the context guard")
	}

	off := &gatedHost{mockHost: &mockHost{}, enabled: map[uint64]bool{}}
	if got, err := guardCommand(ctx, off, 1, cmd); err != nil || !bytes.Equal(got, cmd) {
		t.Fatalf("guarded writes off: guardCommand = (%x, %v), want the command unguarded", got, err)
	}

	strict := errors.New("tenant is strict")
	mapped := WithGuardRefusal(ctx, func(_ context.Context, e *WriteGuardRefusedError) error {
		if e.Key == "__sys:isolation-epoch/acme" {
			return strict
		}
		return nil
	})
	refusedHost, _ := recordingHost(sm.Result{Data: protocol.EncodeGuardRefusal([]byte("__sys:isolation-epoch/acme"))})
	refusedHost.syncReadFn = guardsHold(t, fence, epoch)
	if _, err := propose(mapped, refusedHost, 1, cmd); !errors.Is(err, strict) || !errors.Is(err, ErrNotStored) {
		t.Fatalf("refused epoch guard: error = %v, want the mapped error marked not stored", err)
	}
	if _, err := proposeWithMode(mapped, refusedHost, 1, cmd, writemode.Sync); !errors.Is(err, strict) {
		t.Fatalf("proposeWithMode, refused epoch guard: error = %v, want the mapped error", err)
	}
	otherHost, _ := recordingHost(sm.Result{Data: protocol.EncodeGuardRefusal([]byte("other"))})
	otherHost.syncReadFn = guardsHold(t, fence, epoch)
	if res, err := propose(mapped, otherHost, 1, cmd); err != nil || !errors.As(checkResultError(res), new(*WriteGuardRefusedError)) {
		t.Fatalf("refusal of another key: (%v, %v), want the refusal reported as before", res, err)
	}
}

// TestPropose_StaleGuardIsRefusedBeforeThePayloadIsProposed covers #1576
// round 20 (write_guard.go:336): a guarded write whose guard already fails
// at the group's committed state -- a tightening's epoch committed after
// the write read the old one -- is refused before its payload is proposed,
// so the payload never reaches the shared group's log. A guard that holds
// is proposed as before.
func TestPropose_StaleGuardIsRefusedBeforeThePayloadIsProposed(t *testing.T) {
	const epochKey = "__sys:isolation-epoch/acme"
	epoch, err := NewWriteGuard(Compare{Key: []byte(epochKey), Target: CompareValue, Result: CompareEqual, Value: []byte("e1")})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	strict := errors.New("tenant is strict")
	ctx := WithGuardRefusal(
		WithGuardedWriteCheck(context.Background(), func(context.Context) (WriteGuard, error) { return epoch, nil }),
		func(_ context.Context, e *WriteGuardRefusedError) error {
			if e.Key == epochKey {
				return strict
			}
			return nil
		})

	for _, committed := range []string{"e1", "e2"} {
		host, cmds := recordingHost(sm.Result{})
		var reads []string
		host.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			key, _ := query.([]byte)
			reads = append(reads, string(key))
			return []byte(committed), nil
		}
		svc := NewKVService(host, 1)
		err := svc.Put(ctx, "k", []byte("tenant-data"))
		errMode := svc.PutWithMode(ctx, "k", []byte("tenant-data"), writemode.Sync)
		if len(reads) == 0 || reads[0] != epochKey {
			t.Fatalf("committed %s: guard keys read = %q, want the epoch key read before proposing", committed, reads)
		}
		if committed == "e1" {
			if err != nil || errMode != nil || len(*cmds) != 2 {
				t.Fatalf("guard holds: (%v, %v), %d proposals, want both writes proposed", err, errMode, len(*cmds))
			}
			continue
		}
		if !errors.Is(err, strict) || !errors.Is(errMode, strict) {
			t.Fatalf("stale guard: errors (%v, %v), want the mapped refusal", err, errMode)
		}
		if len(*cmds) != 0 {
			t.Fatalf("stale guard: %d commands proposed, want the payload never proposed", len(*cmds))
		}
	}

	failing := errors.New("read index lost")
	host, cmds := recordingHost(sm.Result{})
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) { return nil, failing }
	if _, err := propose(ctx, host, 1, []byte{kv.OpPut, 0, 0}); !errors.Is(err, failing) || len(*cmds) != 0 {
		t.Fatalf("unreadable guard key: error = %v, %d proposals, want the read error and nothing proposed", err, len(*cmds))
	}
}

// TestPropose_CreateIfAbsentGuardHoldsOnAKeyTheShardLacks covers the #1576
// CI red after round 20: the pebble state machine answers a lookup of a key
// it does not hold with *kv.KeyNotFoundError, and the preflight read must
// take that as the key being absent -- a create-if-absent guard (Value nil)
// holds and the write is proposed -- not as a failed read. A present key
// still refuses the create before its payload is proposed, and any other
// read error still fails the write.
func TestPropose_CreateIfAbsentGuardHoldsOnAKeyTheShardLacks(t *testing.T) {
	const key = "__sys:cluster/barrier/anchor/tenant/acme"
	guard, err := NewWriteGuard(Compare{Key: []byte(key), Target: CompareValue, Result: CompareEqual, Value: nil})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	ctx := WithWriteGuard(context.Background(), guard)

	absent, cmds := recordingHost(sm.Result{})
	absent.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		k, _ := query.([]byte)
		return nil, &kv.KeyNotFoundError{Key: string(k)}
	}
	if err := NewKVService(absent, 1).Put(ctx, key, []byte("pin")); err != nil {
		t.Fatalf("create-if-absent on a key the shard lacks: Put = %v, want nil", err)
	}
	if len(*cmds) != 1 {
		t.Fatalf("create-if-absent on a key the shard lacks: %d proposals, want 1", len(*cmds))
	}

	present, presentCmds := recordingHost(sm.Result{})
	present.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return []byte("other"), nil
	}
	var refused *WriteGuardRefusedError
	if err := NewKVService(present, 1).Put(ctx, key, []byte("pin")); !errors.As(err, &refused) {
		t.Fatalf("create-if-absent on a present key: Put = %v, want *WriteGuardRefusedError", err)
	}
	if len(*presentCmds) != 0 {
		t.Fatalf("create-if-absent on a present key: %d proposals, want 0", len(*presentCmds))
	}

	broken, brokenCmds := recordingHost(sm.Result{})
	readFailed := errors.New("shard unreachable")
	broken.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return nil, readFailed
	}
	if err := NewKVService(broken, 1).Put(ctx, key, []byte("pin")); !errors.Is(err, readFailed) {
		t.Fatalf("failed preflight read: Put = %v, want the read error", err)
	}
	if len(*brokenCmds) != 0 {
		t.Fatalf("failed preflight read: %d proposals, want 0", len(*brokenCmds))
	}
}

// The service-level fence verbs set the marker to the tombstone, to an
// incarnation, or remove it, in the store the resolver names.
func TestKeyspaceReclaimService_FenceAndUnfence(t *testing.T) {
	ctx := context.Background()
	system := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	key := DropFenceKey("acme", "orders")

	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); err != nil {
		t.Fatalf("UnfenceDatabaseKeyspace: %v", err)
	}
	if v, err := system.Get(ctx, key); err != nil || string(v) != "inc-1" {
		t.Fatalf("marker = (%q, %v), want the live incarnation", v, err)
	}
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if v, err := system.Get(ctx, key); err != nil || !bytes.Equal(v, dropFenceTombstone) {
		t.Fatalf("marker = (%q, %v), want the dropped tombstone", v, err)
	}
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); err != nil {
		t.Fatalf("fencing twice must be idempotent: %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); err != nil {
		t.Fatalf("UnfenceDatabaseKeyspace with no incarnation: %v", err)
	}
	if _, err := system.Get(ctx, key); err == nil {
		t.Fatal("an empty incarnation is live while the marker is ABSENT; the marker survived")
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); err != nil {
		t.Fatalf("removing an absent marker must succeed: %v", err)
	}

	var scopeErr *ReclaimScopeError
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "", "", ""); !errors.As(err, &scopeErr) {
		t.Fatalf("unscoped fence: error = %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "", "inc-1", ""); !errors.As(err, &scopeErr) {
		t.Fatalf("unscoped unfence: error = %v", err)
	}
}

// A store that belongs to one database alone -- a dedicated-raft shard --
// IS the incarnation, so its marker is never set to one: it is removed.
func TestKeyspaceReclaimService_UnfencePerDatabaseStoreRemovesTheMarker(t *testing.T) {
	ctx := context.Background()
	shard := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: newMemoryKVSvc()})
	svc.SetStoreResolver(&dedicatedRaftResolver{shard: shard})

	if err := svc.FenceDatabaseKeyspace(ctx, "rt", "orders", "inc-1", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "rt", "orders", "inc-1", ""); err != nil {
		t.Fatalf("UnfenceDatabaseKeyspace: %v", err)
	}
	if _, err := shard.Get(ctx, DropFenceKey("rt", "orders")); err == nil {
		t.Fatal("a per-database store's marker must be absent while the database is live")
	}
}

func TestKeyspaceReclaimService_FenceRoutesThroughTheResolver(t *testing.T) {
	ctx := context.Background()
	system := newMemoryKVSvc()
	dedicated := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	svc.SetStoreResolver(&fixedStoreResolver{target: ReclaimTarget{KV: dedicated}, dedicated: true})

	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if _, err := dedicated.Get(ctx, DropFenceKey("acme", "orders")); err != nil {
		t.Fatalf("the fence is not in the dedicated store: %v", err)
	}
	if _, err := system.Get(ctx, DropFenceKey("acme", "orders")); err == nil {
		t.Fatal("the fence was written to the system store as well")
	}

	svc.SetStoreResolver(&fixedStoreResolver{dedicated: false})
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "billing", "", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if _, err := system.Get(ctx, DropFenceKey("acme", "billing")); err != nil {
		t.Fatalf("a non-dedicated database's fence belongs in the system store: %v", err)
	}
}

func TestKeyspaceReclaimService_FenceFailures(t *testing.T) {
	ctx := context.Background()
	system := newMemoryKVSvc()

	// A resolver error fails both verbs rather than falling back.
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	svc.SetStoreResolver(&fixedStoreResolver{err: errors.New("host down")})
	var unavailable *ReclaimStoreUnavailableError
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); !errors.As(err, &unavailable) {
		t.Fatalf("resolver error: FenceDatabaseKeyspace = %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); !errors.As(err, &unavailable) {
		t.Fatalf("resolver error: UnfenceDatabaseKeyspace = %v", err)
	}

	// A dedicated store that does not exist: nothing to unfence, and a drop
	// refuses to fence the system store in its place.
	svc.SetStoreResolver(&fixedStoreResolver{dedicated: true})
	var fenceErr *DropFenceError
	var missing *FenceStoreMissingError
	err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "", "")
	if !errors.As(err, &fenceErr) || !errors.As(err, &missing) {
		t.Fatalf("missing store: FenceDatabaseKeyspace = %v, want DropFenceError wrapping FenceStoreMissingError", err)
	}
	if fenceErr.Error() == "" || missing.Error() == "" {
		t.Fatal("the fence errors must describe themselves")
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); err != nil {
		t.Fatalf("missing store: UnfenceDatabaseKeyspace = %v, want success", err)
	}

	// A store write failure is reported with the verb that failed.
	boom := errors.New("disk")
	svc = NewKeyspaceReclaimService(ReclaimTarget{KV: &failingReclaimKV{putErr: boom, deleteErr: boom}})
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); !errors.As(err, &fenceErr) || fenceErr.Op != "write" || !errors.Is(err, boom) {
		t.Fatalf("Put failure: FenceDatabaseKeyspace = %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); !errors.As(err, &fenceErr) || fenceErr.Op != "remove" || !errors.Is(err, boom) {
		t.Fatalf("Delete failure: UnfenceDatabaseKeyspace = %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "inc-1", ""); !errors.As(err, &fenceErr) || fenceErr.Op != "mark live" || !errors.Is(err, boom) {
		t.Fatalf("Put failure: UnfenceDatabaseKeyspace = %v", err)
	}
}

// The drop-fence guard names an incarnation: it holds only while the marker
// holds exactly that value, and an empty incarnation holds only while the
// marker is absent.
func TestDropFenceGuard_IsIncarnationScoped(t *testing.T) {
	g, err := DropFenceGuard("acme", "orders", "inc-1")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	if len(g.compares) != 1 {
		t.Fatalf("guard has %d compares, want 1", len(g.compares))
	}
	c, _, err := protocol.DecodeCompare(g.compares[0])
	if err != nil {
		t.Fatalf("DecodeCompare: %v", err)
	}
	tests := []struct {
		name    string
		current []byte
		want    bool
	}{
		{"live incarnation", []byte("inc-1"), true},
		{"a later incarnation of the name", []byte("inc-2"), false},
		{"dropped", dropFenceTombstone, false},
		{"absent", nil, false},
	}
	for _, tt := range tests {
		if got := protocol.CompareHolds(c, tt.current); got != tt.want {
			t.Errorf("%s: guard holds = %v, want %v", tt.name, got, tt.want)
		}
	}

	legacy, err := DropFenceGuard("acme", "orders", "")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	lc, _, _ := protocol.DecodeCompare(legacy.compares[0])
	if !protocol.CompareHolds(lc, nil) {
		t.Error("an empty incarnation must hold while the marker is absent")
	}
	if protocol.CompareHolds(lc, dropFenceTombstone) || protocol.CompareHolds(lc, []byte("inc-2")) {
		t.Error("an empty incarnation must be refused once the name is dropped or created again")
	}
}

// A create must never take a name whose marker holds ANOTHER live
// incarnation -- a database of that name created on another node, whose
// catalog this node does not share. The marker may be claimed only from
// absent or from the dropped tombstone.
func TestKeyspaceReclaimService_UnfenceNeverOverwritesALiveIncarnation(t *testing.T) {
	ctx := context.Background()
	system := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	key := DropFenceKey("acme", "orders")

	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "node-a-incarnation", ""); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "node-b-incarnation", ""); err == nil {
		t.Fatal("a second create overwrote a live incarnation")
	}
	if v, _ := system.Get(ctx, key); string(v) != "node-a-incarnation" {
		t.Fatalf("marker = %q, want node A's incarnation untouched", v)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "", ""); err == nil {
		t.Fatal("removing the marker of a live incarnation must be refused")
	}
	if v, _ := system.Get(ctx, key); string(v) != "node-a-incarnation" {
		t.Fatalf("marker = %q, want node A's incarnation untouched", v)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "node-a-incarnation", ""); err != nil {
		t.Fatalf("re-marking the live incarnation must be idempotent: %v", err)
	}
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "orders", "node-a-incarnation", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "orders", "node-b-incarnation", ""); err != nil {
		t.Fatalf("a create over the dropped tombstone must succeed: %v", err)
	}
}

// TestWriteCheck_RunsChecksInOrderAndStopsAtTheFirstRefusal covers the
// context-carried write checks.
func TestWriteCheck_RunsChecksInOrderAndStopsAtTheFirstRefusal(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, CheckWrite(ctx), "no checks admit the write")
	require.Equal(t, ctx, WithWriteCheck(ctx, nil), "a nil check leaves the context alone")

	var ran []string
	ctx = WithWriteCheck(ctx, func(context.Context) error { ran = append(ran, "first"); return nil })
	ctx = WithWriteCheck(ctx, func(context.Context) error { ran = append(ran, "second"); return errHomeFault })
	ctx = WithWriteCheck(ctx, func(context.Context) error { ran = append(ran, "third"); return nil })
	require.ErrorIs(t, CheckWrite(ctx), errHomeFault)
	require.Equal(t, []string{"first", "second"}, ran)
}

// TestWriteGuard_EqualComparesEveryFrame covers WriteGuard.Equal.
func TestWriteGuard_EqualComparesEveryFrame(t *testing.T) {
	a := WriteGuard{compares: [][]byte{[]byte("x"), []byte("y")}}
	require.True(t, a.Equal(WriteGuard{compares: [][]byte{[]byte("x"), []byte("y")}}))
	require.False(t, a.Equal(WriteGuard{compares: [][]byte{[]byte("x")}}))
	require.False(t, a.Equal(WriteGuard{compares: [][]byte{[]byte("x"), []byte("z")}}))
	require.True(t, WriteGuard{}.Equal(WriteGuard{}))
}

// TestServiceErrors_MessagesNameTheirSubject covers the error messages of
// the tenant home, strict-isolation and log refusals.
func TestServiceErrors_MessagesNameTheirSubject(t *testing.T) {
	cases := map[string]struct {
		err  error
		want string
	}{
		"audit home":          {&AuditHomeNotActiveError{TenantID: "acme"}, `"acme"`},
		"key not found":       {&KeyNotFoundError{Key: "k1"}, "k1"},
		"txn result":          {&TransactionResultError{Err: errHomeFault}, errHomeFault.Error()},
		"strict shared store": {&StrictTenantSharedStoreError{TenantID: "acme", Database: "orders"}, "orders"},
		"factor set sealed":   {&FactorSetSealedError{UserID: 42}, "42"},
		"vector home":         {&TenantVectorHomeError{TenantID: "acme"}, "no tenant home resolver"},
		"vector home cause":   {&TenantVectorHomeError{TenantID: "acme", Err: errHomeFault}, errHomeFault.Error()},
		"database logs exist": {&DatabaseLogsExistError{TenantID: "acme", Database: "orders", Logs: 3}, "3 verifiable"},
		"reserved key":        {&ReservedKeyError{Key: "k"}, "reserved verifiable-log keyspace"},
		"reserved key range":  {&ReservedKeyError{Key: "k", Range: true}, "delete range"},
	}
	for name, tc := range cases {
		require.Contains(t, tc.err.Error(), tc.want, name)
	}
	require.Equal(t, "k1", (&KeyNotFoundError{Key: "k1"}).KeyNotFound())
}
