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

package featuregate

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// withoutSupported makes this binary one that lacks f (an N binary next to
// the N+1 that implements it) for the rest of the test.
func withoutSupported(t *testing.T, f feature.Feature) {
	t.Helper()
	saved := supported
	supported = slices.DeleteFunc(slices.Clone(saved), func(s feature.Feature) bool { return s == f })
	t.Cleanup(func() { supported = saved })
}

// activateInKV commits f's activation record as the activating gate does.
func activateInKV(t *testing.T, kv *memKV, f feature.Feature) {
	t.Helper()
	value, err := json.Marshal(activationRecord{Feature: f, ReplicaID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(f), value); err != nil {
		t.Fatal(err)
	}
}

// TestLedger_NBinaryRefusedBeforeReplayAfterActivation is the T4 rejoin
// below the CLI: a node whose gate (N+1) has seen a feature activated is
// restarted on a binary (N) that lacks the feature. The activation is
// replicated state the N binary reads only after its replica has caught
// up, by which time its state machine has refused the feature's entries
// as an absent capability and advanced past them. The ledger the N+1 gate
// wrote in the data directory refuses the N binary before any shard
// starts, with the refusal the gate itself gives; a node that never saw
// the activation (a rollback before it) starts.
func TestLedger_NBinaryRefusedBeforeReplayAfterActivation(t *testing.T) {
	f := supported[len(supported)-1]
	dir := t.TempDir()
	kv := newMemKV()

	next, err := New(Config{Self: Self{ReplicaID: 2}, SystemShardID: systemShard, Members: threeNodes(),
		RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := next.CheckActivated(context.Background(), kv); err != nil {
		t.Fatalf("CheckActivated with no activation: %v", err)
	}
	withoutSupported(t, f)
	if err := CheckLedger(dir); err != nil {
		t.Fatalf("before %s activates, the N binary is refused (%v); a rollback to N must start", f, err)
	}
	supported = append(supported, f)

	activateInKV(t, kv, f)
	if err := next.CheckActivated(context.Background(), kv); err != nil {
		t.Fatalf("CheckActivated on N+1: %v", err)
	}
	if !next.Enabled(systemShard, f) {
		t.Fatalf("N+1 gate did not enable %s", f)
	}
	recorded, err := ReadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(recorded, f) {
		t.Fatalf("ledger %v does not record %s, which the N+1 gate enabled", recorded, f)
	}
	if err := CheckLedger(dir); err != nil {
		t.Fatalf("CheckLedger on the N+1 binary that implements %s: %v", f, err)
	}

	withoutSupported(t, f)
	err = CheckLedger(dir)
	var refused *UnsupportedFeatureError
	if !errors.As(err, &refused) || refused.Feature != f {
		t.Fatalf("CheckLedger on the N binary = %v, want *UnsupportedFeatureError naming %s", err, f)
	}
	n, err := New(Config{Self: Self{ReplicaID: 2}, SystemShardID: systemShard, Members: threeNodes(),
		RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	gateErr := n.CheckActivated(context.Background(), kv)
	if gateErr == nil || gateErr.Error() != refused.Error() {
		t.Fatalf("the ledger refuses with %q, the gate with %v: want one refusal", refused.Error(), gateErr)
	}
}

// TestLedger_UnwritableLedgerLeavesFeatureDisabled: a gate that cannot
// record an activation does not enable the feature, so this node never
// proposes or serves it while a restart on a binary that lacks it could
// still start and replay past its entries.
func TestLedger_UnwritableLedgerLeavesFeatureDisabled(t *testing.T) {
	f := supported[0]
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	kv := newMemKV()
	activateInKV(t, kv, f)
	g, err := New(Config{Self: Self{ReplicaID: 1}, SystemShardID: systemShard, Members: threeNodes(),
		RefreshInterval: time.Hour, LedgerDir: notADir})
	if err != nil {
		t.Fatal(err)
	}
	err = g.CheckActivated(context.Background(), kv)
	var ledgerErr *LedgerError
	if !errors.As(err, &ledgerErr) {
		t.Fatalf("CheckActivated with an unwritable ledger = %v, want *LedgerError", err)
	}
	if g.Enabled(systemShard, f) {
		t.Fatalf("%s enabled though the ledger did not record it", f)
	}
	if g.ActivationsLoaded() {
		t.Fatal("activations reported loaded though the ledger did not record them")
	}
}

// TestLedger_ActivateRecordsBeforeEnabling: the gate that activates a
// feature cluster-wide records it in its own ledger before enabling it.
func TestLedger_ActivateRecordsBeforeEnabling(t *testing.T) {
	dir := t.TempDir()
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard,
		Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Start(context.Background(), kv, store); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "the feature was not activated once every node advertised it")
	if !kv.has(ActivationPrefix + string(GuardedWrites)) {
		t.Fatal("the gate enabled GuardedWrites without recording its activation")
	}
	recorded, err := ReadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range supported {
		if g.Activated(f) && !slices.Contains(recorded, f) {
			t.Fatalf("%s enabled by activate but not in the ledger %v", f, recorded)
		}
	}
}

// TestLedger_RecordMergesAndRejectsCorruption: records accumulate, a
// repeated record leaves the file alone, a missing ledger records none,
// and an unreadable one refuses rather than starting the binary blind.
func TestLedger_RecordMergesAndRejectsCorruption(t *testing.T) {
	dir := t.TempDir()
	if got, err := ReadLedger(dir); err != nil || len(got) != 0 {
		t.Fatalf("ReadLedger on an empty data directory = %v, %v", got, err)
	}
	if err := RecordCommitted(dir, "b", "a"); err != nil {
		t.Fatal(err)
	}
	if err := RecordCommitted(dir, "a", "c"); err != nil {
		t.Fatal(err)
	}
	got, err := ReadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []feature.Feature{"a", "b", "c"}) {
		t.Fatalf("ledger = %v, want [a b c]", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != LedgerFile {
		t.Fatalf("data directory holds %v, want only %s", entries, LedgerFile)
	}

	if err := os.WriteFile(filepath.Join(dir, LedgerFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	var ledgerErr *LedgerError
	if err := CheckLedger(dir); !errors.As(err, &ledgerErr) {
		t.Fatalf("CheckLedger on a corrupt ledger = %v, want *LedgerError", err)
	}
}

// Several hosts of one node each hold a DataLedger on the node's directory:
// features they record at the same time are all in the ledger afterwards.
func TestDataLedger_ConcurrentLedgersOfOneDirectoryLoseNothing(t *testing.T) {
	dir := t.TempDir()
	var wg sync.WaitGroup
	errs := make([]error, len(supported))
	for i, f := range supported {
		wg.Go(func() { errs[i] = NewDataLedger(dir).Record(f) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	got, err := ReadLedger(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := slices.Sorted(slices.Values(supported)); !slices.Equal(got, want) {
		t.Fatalf("ledger = %v, want %v", got, want)
	}
}

// requireLedgerError asserts err is a *LedgerError for op on dir's ledger
// that names both and unwraps to its cause.
func requireLedgerError(t *testing.T, err error, op, dir string) *LedgerError {
	t.Helper()
	var ledgerErr *LedgerError
	if !errors.As(err, &ledgerErr) {
		t.Fatalf("err = %v, want *LedgerError", err)
	}
	path := filepath.Join(dir, LedgerFile)
	if ledgerErr.Op != op || ledgerErr.Path != path {
		t.Fatalf("LedgerError op %q path %q, want %q %q", ledgerErr.Op, ledgerErr.Path, op, path)
	}
	if errors.Unwrap(ledgerErr) == nil || errors.Unwrap(ledgerErr) != ledgerErr.Err {
		t.Fatalf("LedgerError does not unwrap to its cause %v", ledgerErr.Err)
	}
	msg := ledgerErr.Error()
	if !strings.Contains(msg, op+" activation ledger "+path) || !strings.Contains(msg, ledgerErr.Err.Error()) {
		t.Fatalf("LedgerError message %q does not name the operation, the ledger and the cause", msg)
	}
	return ledgerErr
}

// Every step of a ledger write that fails is reported as a *LedgerError
// naming the step, the ledger keeps its previous content, and no temporary
// file is left in the data directory.
func TestLedger_WriteFailuresAreLedgerErrors(t *testing.T) {
	t.Run("data directory under a file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(file, "data")
		requireLedgerError(t, writeLedger(dir, []byte(`{"activated":["a"]}`)), "create directory for", dir)
	})

	t.Run("read-only data directory", func(t *testing.T) {
		dir := readOnlyDir(t)
		ledgerErr := requireLedgerError(t, RecordCommitted(dir, "a"), "create", dir)
		if !errors.Is(ledgerErr, fs.ErrPermission) {
			t.Fatalf("cause %v, want a permission error", ledgerErr.Err)
		}
		if got, err := ReadLedger(dir); err != nil || len(got) != 0 {
			t.Fatalf("after a failed record the ledger reads %v, %v; want empty", got, err)
		}
	})

	t.Run("ledger path is a directory", func(t *testing.T) {
		dir := t.TempDir()
		blocker := filepath.Join(dir, LedgerFile)
		if err := os.Mkdir(blocker, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(blocker, "keep"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		requireLedgerError(t, writeLedger(dir, []byte(`{"activated":["a"]}`)), "replace", dir)
		requireLedgerError(t, RecordCommitted(dir, "a"), "read", dir)
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != LedgerFile {
			t.Fatalf("data directory holds %v after a failed write, want only %s", entries, LedgerFile)
		}
	})

	t.Run("corrupt ledger", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, LedgerFile)
		if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		requireLedgerError(t, RecordCommitted(dir, "a"), "decode", dir)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != "{" {
			t.Fatalf("a record over a corrupt ledger rewrote it to %q", data)
		}
	})
}

// The package-level check a node runs before it opens its log refuses an
// activated feature this binary does not implement.
func TestCheckActivated_RefusesAnUnimplementedActivation(t *testing.T) {
	f := supported[len(supported)-1]
	kv := newMemKV()
	activateInKV(t, kv, f)
	if err := CheckActivated(context.Background(), kv); err != nil {
		t.Fatalf("CheckActivated on a binary that implements %s: %v", f, err)
	}
	withoutSupported(t, f)
	var refused *UnsupportedFeatureError
	if err := CheckActivated(context.Background(), kv); !errors.As(err, &refused) || refused.Feature != f {
		t.Fatalf("CheckActivated = %v, want *UnsupportedFeatureError naming %s", err, f)
	}

	// An activation store that cannot be read refuses too: the node cannot
	// know it implements what the cluster activated.
	kv.listErr = errors.New("unavailable")
	var storeErr *StoreError
	if err := CheckActivated(context.Background(), kv); !errors.As(err, &storeErr) || !errors.Is(err, kv.listErr) {
		t.Fatalf("CheckActivated on an unreadable store = %v, want *StoreError wrapping its cause", err)
	}
}

// Recording features the ledger already holds leaves the file untouched.
func TestLedger_RecordOfKnownFeaturesDoesNotRewrite(t *testing.T) {
	dir := t.TempDir()
	if err := RecordCommitted(dir, "a", "b"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, LedgerFile)
	old := time.Unix(1, 0)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if err := RecordCommitted(dir, "b", "a"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(old) {
		t.Fatal("recording features the ledger already holds rewrote it")
	}
	if got, err := ReadLedger(dir); err != nil || !slices.Equal(got, []feature.Feature{"a", "b"}) {
		t.Fatalf("ledger = %v, %v; want [a b]", got, err)
	}
}

// TestLedger_RetryAfterFailedDirSyncResyncs is Codex round 30 P1
// (ledger.go:122): a write whose rename landed but whose directory sync
// failed leaves the feature in the visible file; a retry must not
// acknowledge it until the directory sync succeeds.
func TestLedger_RetryAfterFailedDirSyncResyncs(t *testing.T) {
	dir := t.TempDir()
	syncErr := errors.New("injected directory sync failure")
	syncs := 0
	orig := syncLedgerDir
	syncLedgerDir = func(string) error { syncs++; return syncErr }
	t.Cleanup(func() { syncLedgerDir = orig })

	if err := RecordCommitted(dir, "a"); !errors.Is(err, syncErr) {
		t.Fatalf("first record = %v; want the directory sync failure", err)
	}
	if got, err := ReadLedger(dir); err != nil || !slices.Equal(got, []feature.Feature{"a"}) {
		t.Fatalf("ledger after the failed sync = %v, %v; want [a] visible", got, err)
	}
	if err := RecordCommitted(dir, "a"); !errors.Is(err, syncErr) {
		t.Fatalf("retry = %v; want the directory sync failure again, not an acknowledgement", err)
	}
	syncLedgerDir = orig
	if err := RecordCommitted(dir, "a"); err != nil {
		t.Fatalf("retry with a working directory sync = %v; want nil", err)
	}
	if syncs != 2 {
		t.Fatalf("injected sync ran %d times; want 2", syncs)
	}
}

// A feature the cluster activates but this node cannot record in its ledger
// stays disabled here: enabling it would let an N binary replay its entries
// after a rollback.
func TestLedger_UnrecordableActivationStaysDisabled(t *testing.T) {
	dir := readOnlyDir(t)
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard,
		Members: threeNodes(), RefreshInterval: time.Hour, LedgerDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Start(context.Background(), kv, store); err != nil {
		t.Fatal(err)
	}
	g.activate(context.Background(), kv)
	// Record before activate: a node that cannot record the feature holds
	// the cluster activation back (TestActivate_UnwritableLedgerBlocksTheClusterActivation).
	if kv.has(ActivationPrefix + string(GuardedWrites)) {
		t.Fatal("the cluster activated GuardedWrites though node 1 could not record it")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if g.Activated(GuardedWrites) {
		t.Fatal("GuardedWrites enabled though the ledger could not record it")
	}
	if recorded, err := ReadLedger(dir); err != nil || len(recorded) != 0 {
		t.Fatalf("ledger = %v, %v; want empty", recorded, err)
	}
}

// readOnlyDir returns a data directory created read-only (0o500), so the
// ledger cannot create a file in it. It is born with that mode, so no chmod
// has to undo it: the empty directory is removed with its parent temp dir.
// A process that writes through the mode anyway (CAP_DAC_OVERRIDE) skips
// the test.
func readOnlyDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	if probe, err := os.CreateTemp(dir, "probe-*"); err == nil {
		_ = probe.Close()
		_ = os.Remove(probe.Name())
		t.Skip("the directory is writable despite its mode (running with CAP_DAC_OVERRIDE)")
	}
	return dir
}
