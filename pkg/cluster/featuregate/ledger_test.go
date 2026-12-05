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

package featuregate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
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
	store, kv := newLeaseStore(), newMemKV()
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
	if err := RecordActivated(dir, "b", "a"); err != nil {
		t.Fatal(err)
	}
	if err := RecordActivated(dir, "a", "c"); err != nil {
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
