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

package lifecycle_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	historyRaftAddr    = "127.0.0.1:63991"
	namedKeyRecordRoot = "__sys:dek/keys/"
)

// eraseGateHost is a raft host whose KeyHistoryErase feature is active or
// not as inactive says.
type eraseGateHost struct {
	*raftbackend.HostAdapter
	inactive atomic.Bool
}

func (h *eraseGateHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	if f == featuregate.KeyHistoryErase && h.inactive.Load() {
		return false
	}
	return h.HostAdapter.FeatureEnabled(shardID, f)
}

// newRaftMVCCHost is a one-replica raft host whose shared shard runs the mvcc
// state machine on disk.
func newRaftMVCCHost(t *testing.T) *eraseGateHost {
	t.Helper()
	root := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir:        filepath.Join(root, "wal"),
		NodeHostDir:   filepath.Join(root, "nodehost"),
		RaftAddress:   historyRaftAddr,
		ListenAddress: historyRaftAddr,
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	createFn := store.NewMVCCCreateFuncWith(nil, store.WithLessor(lease.NewLessor()), store.WithLogs(), store.WithNoSync())
	if err := host.StartShard(map[uint64]string{1: historyRaftAddr}, false, createFn, quicraftconfig.Config{
		ShardID: shard.ShardKV, ReplicaID: 1,
	}); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	adapter := &eraseGateHost{HostAdapter: raftbackend.New(host)}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := service.NewKVService(adapter, shard.ShardKV).Put(ctx, "ready", []byte("1"))
		cancel()
		if err == nil {
			return adapter
		}
		if time.Now().After(deadline) {
			t.Fatalf("the shard takes no write: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// destroyTrail is an audit.AuditLogger that keeps every event.
type destroyTrail struct {
	mu     sync.Mutex
	events []audit.AuditEvent
}

func (a *destroyTrail) Emit(_ context.Context, ev audit.AuditEvent) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, ev)
	return nil
}

func (a *destroyTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return &audit.Page{}, nil
}

func (a *destroyTrail) Close() error { return nil }

// storedRevision is one revision of a record and what it held.
type storedRevision struct {
	key      string
	revision int64
	value    []byte
}

// destroyFixture is a node over a store with revisions, whose prefix tenant
// acme has the named keys orders and invoices and a default keyring, each
// rotated once after the revision recorded for it.
type destroyFixture struct {
	node                      *lifecycle.Node
	trail                     *destroyTrail
	acme                      context.Context
	orders, invoices, keyring storedRevision
}

func newDestroyFixture(t *testing.T, host service.AdminHost) *destroyFixture {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	trail := &destroyTrail{}
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:            host,
		WatchHub:        hub,
		DataDir:         t.TempDir(),
		KeyWrapRegistry: fakeSoftwareKeyWrapRegistry(),
		AuditLogger:     trail,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	ctx := context.Background()
	if _, err := node.Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	f := &destroyFixture{node: node, trail: trail, acme: auth.WithIdentity(tenant.WithTenantID(ctx, "acme"),
		&auth.Identity{TenantID: "acme", Subject: "alice"})}
	for _, name := range []string{"orders", "invoices"} {
		if _, err := node.DEK.CreateKey(f.acme, "", name); err != nil {
			t.Fatalf("CreateKey(%s): %v", name, err)
		}
	}
	if _, err := node.DEK.Encrypt(f.acme, "", "", []byte("v"), nil); err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	ns := tenant.IdentityNamespace("acme")
	f.orders = f.current(t, ns+namedKeyRecordRoot+"orders")
	f.invoices = f.current(t, ns+namedKeyRecordRoot+"invoices")
	f.keyring = f.current(t, ns+keyringRecordKey)
	for _, name := range []string{"orders", "invoices", ""} {
		if _, err := node.DEK.Rotate(f.acme, "", name); err != nil {
			t.Fatalf("Rotate(%q): %v", name, err)
		}
	}
	for _, rev := range []storedRevision{f.orders, f.invoices, f.keyring} {
		f.assertReadable(t, rev)
	}
	return f
}

func (f *destroyFixture) current(t *testing.T, key string) storedRevision {
	t.Helper()
	kv, err := f.node.MVCC.GetRevision(context.Background(), key)
	if err != nil {
		t.Fatalf("GetRevision(%s): %v", key, err)
	}
	return storedRevision{key: key, revision: kv.ModRevision, value: kv.Value}
}

func (f *destroyFixture) assertReadable(t *testing.T, rev storedRevision) {
	t.Helper()
	kv, err := f.node.MVCC.GetAtRevision(context.Background(), rev.key, rev.revision)
	if err != nil || !bytes.Equal(kv.Value, rev.value) {
		t.Fatalf("revision %d of %s is not readable as it was written: %v", rev.revision, rev.key, err)
	}
}

// destroyOutcome is the last outcome record of a destroy.
func (f *destroyFixture) destroyOutcome(t *testing.T) audit.AuditEvent {
	t.Helper()
	f.trail.mu.Lock()
	defer f.trail.mu.Unlock()
	for i := len(f.trail.events) - 1; i >= 0; i-- {
		if f.trail.events[i].Action == "dek.key_destroy" {
			return f.trail.events[i]
		}
	}
	t.Fatal("the destroy left no audit record")
	return audit.AuditEvent{}
}

// TestDestroyedKeyIsReadableAtNoRevision destroys a named key and reads the
// revisions its record had before, on a standalone and on a raft-backed
// store: each is refused as compacted, while another key's and the default
// keyring's earlier revisions stay readable.
func TestDestroyedKeyIsReadableAtNoRevision(t *testing.T) {
	for name, newHost := range map[string]func(*testing.T) service.AdminHost{
		"standalone": func(t *testing.T) service.AdminHost {
			host := newLeasedMVCCHost(t)
			t.Cleanup(func() { _ = host.Close() })
			return host
		},
		"raft": func(t *testing.T) service.AdminHost { return newRaftMVCCHost(t) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newDestroyFixture(t, newHost(t))
			rotated := f.current(t, f.orders.key)
			st, err := f.node.DEK.DestroyKey(f.acme, "", "orders")
			if err != nil || st.DestroyedAt == nil {
				t.Fatalf("DestroyKey = %+v, %v", st, err)
			}

			for _, rev := range []storedRevision{f.orders, rotated} {
				var compacted *service.RevisionCompactedError
				if kv, err := f.node.MVCC.GetAtRevision(context.Background(), rev.key, rev.revision); !errors.As(err, &compacted) {
					t.Errorf("revision %d of the destroyed key reads as (%v, %v), want a compacted refusal", rev.revision, kv, err)
				}
			}
			tombstone := f.current(t, f.orders.key)
			f.assertReadable(t, tombstone)
			f.assertReadable(t, f.invoices)
			f.assertReadable(t, f.keyring)

			ev := f.destroyOutcome(t)
			if ev.Outcome != audit.OutcomeSuccess || ev.Actor != "alice" || ev.TenantID != "acme" ||
				ev.Attributes["earlier_revisions"] != "removed" || ev.Attributes["key_name"] != "orders" {
				t.Errorf("destroy recorded as %+v, want alice's success naming the key and the removal", ev)
			}

			// A repeat runs the removal again and keeps the first timestamp.
			again, err := f.node.DEK.DestroyKey(f.acme, "", "orders")
			if err != nil || !again.DestroyedAt.Equal(*st.DestroyedAt) {
				t.Fatalf("repeated DestroyKey = %+v, %v; want the first timestamp", again, err)
			}
			if _, err := f.node.MVCC.GetAtRevision(context.Background(), tombstone.key, tombstone.revision); !errors.As(err, new(*service.RevisionCompactedError)) {
				t.Errorf("the repeat kept the revision before it: %v", err)
			}
		})
	}
}

// TestDestroyKeyIsRefusedWhileTheFeatureIsInactive: with a member that cannot
// apply the removal the destroy clears nothing, and succeeds once the feature
// is active.
func TestDestroyKeyIsRefusedWhileTheFeatureIsInactive(t *testing.T) {
	host := newRaftMVCCHost(t)
	f := newDestroyFixture(t, host)
	before := f.current(t, f.orders.key)
	host.inactive.Store(true)

	var inactive *feature.NotActiveError
	if _, err := f.node.DEK.DestroyKey(f.acme, "", "orders"); !errors.As(err, &inactive) || inactive.Feature != featuregate.KeyHistoryErase {
		t.Fatalf("DestroyKey = %v, want a key-history-erase NotActiveError", err)
	}
	if after := f.current(t, f.orders.key); after.revision != before.revision || !bytes.Equal(after.value, before.value) {
		t.Fatalf("the refused destroy wrote revision %d over %d", after.revision, before.revision)
	}
	f.assertReadable(t, f.orders)
	if _, err := f.node.DEK.Encrypt(f.acme, "", "orders", []byte("v"), nil); err != nil {
		t.Fatalf("Encrypt after a refused destroy: %v", err)
	}
	if ev := f.destroyOutcome(t); ev.Outcome != audit.OutcomeFailure+":destroy-failed" || ev.Attributes["earlier_revisions"] != nil {
		t.Errorf("refused destroy recorded as %+v, want a failure", ev)
	}

	host.inactive.Store(false)
	if _, err := f.node.DEK.DestroyKey(f.acme, "", "orders"); err != nil {
		t.Fatalf("DestroyKey with the feature active: %v", err)
	}
	if _, err := f.node.MVCC.GetAtRevision(context.Background(), f.orders.key, f.orders.revision); !errors.As(err, new(*service.RevisionCompactedError)) {
		t.Fatalf("the earlier revision survived the destroy: %v", err)
	}
}

// TestDestroyKeyInAnIsolatedTenantsHome: the removal reaches a tenant's own
// store through every wrapper around it.
func TestDestroyKeyInAnIsolatedTenantsHome(t *testing.T) {
	node, registry := buildRoutedIAMNode(t)
	ctx := context.Background()
	const id = "vault-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Vault Tenant", tenant.IsolationBarrier, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := registry.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	caller := tenant.WithTenantID(ctx, id)
	if _, err := node.DEK.CreateKey(caller, "", "orders"); err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	if st, err := node.DEK.DestroyKey(caller, "", "orders"); err != nil || st.DestroyedAt == nil {
		t.Fatalf("DestroyKey = %+v, %v", st, err)
	}
	if _, err := node.DEK.Encrypt(caller, "", "orders", []byte("v"), nil); !errors.Is(err, dek.ErrKeyDestroyed) {
		t.Fatalf("Encrypt under the destroyed key = %v, want ErrKeyDestroyed", err)
	}
}
