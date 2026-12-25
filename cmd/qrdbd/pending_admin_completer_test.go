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
