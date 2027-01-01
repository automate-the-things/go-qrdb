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

//go:build qrdb_embedded

package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

const nodeWatchersWait = 10 * time.Second

// The embedded node runs the node's own watchers while it serves, standalone
// and raft: a listener gets each hold as it is placed and lifted, the answers
// follow, and StopEmbedded ends the listener.
func TestStartEmbedded_RunsTheNodesWatchers(t *testing.T) {
	for name, cfg := range map[string]EmbeddedConfig{
		"standalone":  {StorageBackend: "memory"},
		"raft pebble": {StorageBackend: "pebble", RaftEnabled: true},
		"raft mvcc":   {StorageBackend: "mvcc", RaftEnabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			cfg.DataDir = t.TempDir()
			cfg.Audit = &EmbeddedAuditConfig{Enabled: true}
			log := testLogger(t)
			conn := NewConnectionBinding(log)
			esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
			if err := esb.StartEmbedded(&cfg); err != nil {
				t.Fatalf("StartEmbedded: %v", err)
			}
			t.Cleanup(func() {
				if esb.running.Load() {
					_ = esb.StopEmbedded()
				}
			})

			node := esb.svcNode.Holds
			anyone := func(context.Context, *auth.Identity) error { return nil }
			if err := errors.Join(
				node.Registry().RegisterKind("tenant"),
				node.Registry().RegisterSource("billing", anyone, "unpaid"),
			); err != nil {
				t.Fatalf("register: %v", err)
			}
			listener := node.Listen()
			ctx, cancel := context.WithTimeout(context.Background(), nodeWatchersWait)
			defer cancel()
			ctx = auth.WithIdentity(ctx, &auth.Identity{Subject: "ada", TenantID: "ops"})
			id := holds.ID{Kind: "tenant", Target: "acme", Source: "billing"}
			check := func(change holds.Change, held bool) {
				t.Helper()
				if got, err := listener.Next(ctx); err != nil || got != (holds.Event{Change: change, ID: id}) {
					t.Fatalf("Next = %+v, %v, want %s %+v", got, err, change, id)
				}
				if got, _, err := node.IsHeld(ctx, "tenant", "acme"); err != nil || got != held {
					t.Fatalf("IsHeld = %v, %v, want %v", got, err, held)
				}
			}
			if _, err := node.Place(ctx, id, "unpaid", ""); err != nil {
				t.Fatalf("Place: %v", err)
			}
			check(holds.ChangePlaced, true)
			if _, err := node.Lift(ctx, id); err != nil {
				t.Fatalf("Lift: %v", err)
			}
			check(holds.ChangeLifted, false)

			if err := esb.StopEmbedded(); err != nil {
				t.Fatalf("StopEmbedded: %v", err)
			}
			var ended *holds.ListenerEndedError
			if got, err := listener.Next(ctx); !errors.As(err, &ended) {
				t.Fatalf("Next after StopEmbedded = %+v, %v, want a ListenerEndedError", got, err)
			}
		})
	}
}
