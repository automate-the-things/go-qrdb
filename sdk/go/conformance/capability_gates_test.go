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

package conformance

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The capability gates (docs/run-modes/engineering.md, Capability gates):
// mvcc.enabled, watch.enabled and lease.enabled set to false turn off what the
// node serves its callers. The same call is refused the same way on every
// transport, standalone and clustered, and the report agrees with it.

// capabilityGate turns one key off and names the services that go with it.
type capabilityGate struct {
	key     string
	turnOff func(*qrdbconfig.Config)
	refused []string
}

func capabilityGates() []capabilityGate {
	return []capabilityGate{
		{"mvcc.enabled", func(c *qrdbconfig.Config) { c.MVCC.Enabled = qrdbconfig.BoolPtr(false) }, []string{"mvcc"}},
		{"watch.enabled", func(c *qrdbconfig.Config) { c.Watch.Enabled = qrdbconfig.BoolPtr(false) }, []string{"watch", "lock"}},
		{"lease.enabled", func(c *qrdbconfig.Config) { c.Lease.Enabled = qrdbconfig.BoolPtr(false) }, []string{"lease", "lock"}},
	}
}

// gateCells is the grid the gates are held to: both modes, on every transport.
// The raft cells name the mvcc state machine, so a service reported off is off
// by its key alone.
func gateCells() []cell {
	var cells []cell
	for _, tk := range transportKinds {
		cells = append(cells,
			cell{backend: database.BackendMemory, mode: standalone, transport: tk},
			cell{backend: database.BackendPebble, mode: raft, transport: tk, smType: "mvcc"},
		)
	}
	return cells
}

// gatedCalls is one call per service a gate can turn off. The lock call takes
// lockKey and leaves it held, so each set of calls names its own.
func gatedCalls(t *testing.T, client *sdk.Client, lockKey string) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"mvcc": func(ctx context.Context) error {
			_, err := client.MVCC().CurrentRevision(ctx)
			return err
		},
		"watch": func(ctx context.Context) error { return openWatch(t, ctx, client) },
		"lease": func(ctx context.Context) error {
			_, err := client.Lease().LeaseGrant(ctx, 30)
			return err
		},
		"lock": func(ctx context.Context) error {
			_, err := client.Lock().LockTryLock(ctx, &transport.LockAcquireRequest{Key: lockKey, HolderID: "a", TTL: 30})
			return err
		},
	}
}

// openWatch opens a watch and returns its refusal, whether the transport gives
// it on the call or as the stream's first answer, or nil once the watch
// delivers an event.
func openWatch(t *testing.T, parent context.Context, client *sdk.Client) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	ch, err := client.Watch().WatchPrefix(ctx, "gate/watch/", transport.WatchOptions{})
	if err != nil {
		return err
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case resp, ok := <-ch:
			if !ok {
				return errors.New("the watch stream closed without an answer")
			}
			if err := resp.Err(); err != nil {
				return err
			}
			if len(resp.Events) > 0 {
				return nil
			}
		case <-tick.C:
			if err := client.KV().Put(ctx, "gate/watch/a", []byte("1")); err != nil {
				t.Errorf("put: %v", err)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// assertGated holds client to gate: each service it turns off is refused with
// the typed refusal naming the key, and each other one is served.
func assertGated(t *testing.T, ctx context.Context, client *sdk.Client, lockKey string, gate capabilityGate) {
	t.Helper()
	off := map[string]bool{}
	for _, svc := range gate.refused {
		off[svc] = true
	}
	for svc, call := range gatedCalls(t, client, lockKey) {
		err := call(subtestCtx(t, ctx))
		if !off[svc] {
			if err != nil {
				t.Errorf("%s: %s must stay served, got %v", gate.key, svc, err)
			}
			continue
		}
		var unsupported *transport.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Errorf("%s: %s = %T (%v), want *transport.CapabilityUnsupportedError", gate.key, svc, err, err)
			continue
		}
		if !strings.Contains(err.Error(), gate.key) {
			t.Errorf("%s: the refusal of %s does not name the key: %v", gate.key, svc, err)
		}
	}
}

// TestCapabilityGates_RefusedOnEveryTransport is the acceptance test of the
// three gates (go-qrdb#2934).
func TestCapabilityGates_RefusedOnEveryTransport(t *testing.T) {
	perms := append([]permission.Permission{permission.AdminCapabilities, permission.DatabasesCreate, permission.DatabasesCreateRaft}, coordinationPermissions...)
	for _, gate := range capabilityGates() {
		for _, c := range gateCells() {
			t.Run(gate.key+"/"+c.name(), func(t *testing.T) {
				c.parallel(t)
				cfg := c.config(t)
				gate.turnOff(cfg)
				client, ctx, _ := c.bootConfigured(t, cfg, perms)

				assertGated(t, ctx, client, "gate/node", gate)
				backend := string(c.backend)
				if c.mode == raft {
					backend = "raft"
				}
				if _, err := client.Database().CreateDatabase(subtestCtx(t, ctx), transport.CreateDatabaseRequest{Name: "gated", Backend: backend}); err != nil {
					t.Fatalf("create a database: %v", err)
				}
				scoped, err := client.DatabaseScoped("gated")
				if err != nil {
					t.Fatalf("scope to the created database: %v", err)
				}
				assertGated(t, ctx, scoped, "gate/database", gate)

				caps, err := client.Admin().Capabilities(subtestCtx(t, ctx))
				if err != nil {
					t.Fatalf("capabilities: %v", err)
				}
				off := map[string]bool{}
				for _, svc := range gate.refused {
					off[svc] = true
				}
				for svc, reported := range map[string]bool{"mvcc": caps.MVCC, "watch": caps.Watch, "lease": caps.Lease, "lock": caps.Lock} {
					if reported == off[svc] {
						t.Errorf("%s: %s is reported %v", gate.key, svc, reported)
					}
				}
			})
		}
	}
}

// TestCapabilityGates_TheNodesOwnUsesKeepWorking: with every gate off the
// engines are still built. The node's own services watch, lock, lease, and
// expire a lease with the key attached to it, while its callers are refused.
func TestCapabilityGates_TheNodesOwnUsesKeepWorking(t *testing.T) {
	for _, c := range []cell{
		{backend: database.BackendMemory, mode: standalone, transport: embeddedTransport},
		{backend: database.BackendPebble, mode: raft, transport: embeddedTransport, smType: "mvcc"},
	} {
		t.Run(c.name(), func(t *testing.T) {
			c.parallel(t)
			cfg := c.config(t)
			for _, gate := range capabilityGates() {
				gate.turnOff(cfg)
			}
			client, caller, n := c.bootConfigured(t, cfg, coordinationPermissions)
			for svc, call := range gatedCalls(t, client, "gate/node") {
				var unsupported *transport.CapabilityUnsupportedError
				if err := call(subtestCtx(t, caller)); !errors.As(err, &unsupported) {
					t.Errorf("caller's %s = %v, want *transport.CapabilityUnsupportedError", svc, err)
				}
			}

			own := n.Services()
			ctx := boundedCtx(t)
			watcher, err := own.Watch.WatchPrefix(ctx, "own/")
			if err != nil {
				t.Fatalf("the node's own watch: %v", err)
			}
			defer func() { _ = watcher.Close() }()

			held, err := own.Lock.TryLock(ctx, "own-lock", "node", 30*time.Second, false)
			if err != nil {
				t.Fatalf("the node's own lock: %v", err)
			}
			if err := own.Lock.Unlock(ctx, "own-lock", held.FencingToken); err != nil {
				t.Fatalf("release the node's own lock: %v", err)
			}

			granted, err := own.Lease.Grant(ctx, 2)
			if err != nil {
				t.Fatalf("the node's own lease: %v", err)
			}
			if _, err := own.MVCC.PutWithLease(ctx, "own/leased", []byte("v"), granted.ID); err != nil {
				t.Fatalf("the node's own leased write: %v", err)
			}
			awaitExpiry(t, ctx, own.MVCC)
			select {
			case _, ok := <-watcher.Events():
				if !ok {
					t.Error("the node's own watch ended")
				}
			case <-ctx.Done():
				t.Error("the node's own watch delivered nothing")
			}
		})
	}
}

// awaitExpiry waits until the sweeper has expired the lease of "own/leased"
// and deleted the key with it.
func awaitExpiry(t *testing.T, ctx context.Context, mvcc service.MVCCKVServicer) {
	t.Helper()
	deadline := time.After(2*time.Second + lease.DefaultExpiryInterval + expiryRevokeAllowance)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := mvcc.GetRevision(ctx, "own/leased"); err != nil {
			var missing *service.KeyNotFoundError
			if !errors.As(err, &missing) {
				t.Fatalf("read of the leased key: %v", err)
			}
			return
		}
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatal("the lease did not expire: nothing swept it")
		}
	}
}
