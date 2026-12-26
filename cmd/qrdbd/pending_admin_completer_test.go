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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// TestPendingAdminCompleter_NodeWithPendingAdmins proves qrdbd hands the
// auth middleware the node itself as the completer of a pending first admin
// (go-qrdb#1851) when the node keeps pending admins.
func TestPendingAdminCompleter_NodeWithPendingAdmins(t *testing.T) {
	node := &lifecycle.Node{PendingAdmins: tenantadmin.NewKVStore(kvstore.NewMemoryKVStore())}
	c := pendingAdminCompleter(node)
	if c == nil {
		t.Fatal("pendingAdminCompleter(node) = nil, want the node")
	}
	if got, ok := c.(*lifecycle.Node); !ok || got != node {
		t.Fatalf("pendingAdminCompleter(node) = %#v, want the node", c)
	}
}

// TestPendingAdminCompleter_NoPendingAdmins proves a node keeping no pending
// admins, and no node, give the middleware no completer: a nil interface, not
// a typed nil, so the middleware's nil check holds.
func TestPendingAdminCompleter_NoPendingAdmins(t *testing.T) {
	if c := pendingAdminCompleter(nil); c != nil {
		t.Fatalf("pendingAdminCompleter(nil) = %#v, want nil", c)
	}
	if c := pendingAdminCompleter(&lifecycle.Node{}); c != nil {
		t.Fatalf("pendingAdminCompleter(node without pending admins) = %#v, want nil", c)
	}
}
