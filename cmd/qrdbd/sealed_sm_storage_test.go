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

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildSMCreateFunc_EverySMStorageBuildsUnderTheBarrier pins that the
// seal barrier refuses no --raft-sm-storage at start: pebble and file storage are
// opened on the barrier's encfs and memory storage persists nothing, so every
// storage-generic --raft-sm-type builds over each, as do the types that carry their own
// storage.
func TestBuildSMCreateFunc_EverySMStorageBuildsUnderTheBarrier(t *testing.T) {
	sealed := atrest.New(sealtest.UnsealedBarrier(t))
	lr, hub := lease.NewLessor(), watch.NewHub()
	t.Cleanup(hub.Close)

	for _, tc := range []struct{ smType, storage string }{
		{"disk", "file"},
		{"fast", "file"},
		{"disk", "pebble"},
		{"fast", ""},
		{"disk", "memory"},
		{"memory", ""},
		{"pebble", ""},
		{"mvcc", ""},
	} {
		f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: tc.smType, SMStorage: tc.storage, DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
		fn, err := buildSMCreateFunc(f, sealed, lr, hub)
		if err != nil {
			t.Fatalf("--raft-sm-type %s --raft-sm-storage %q under the barrier: %v", tc.smType, tc.storage, err)
		}
		if fn == nil {
			t.Errorf("--raft-sm-type %s --raft-sm-storage %q built no factory", tc.smType, tc.storage)
		}
	}

	// The barrier off: storage-backed disk builds, as it always has.
	f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: "disk", SMStorage: "file", DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	if _, err := buildSMCreateFunc(f, atrest.New(nil), lr, hub); err != nil {
		t.Fatalf("--raft-sm-type disk --raft-sm-storage file with the barrier off: %v", err)
	}
}

// logsHolder is satisfied by both store.MVCCStateMachine and
// store.PebbleStateMachine.
type logsHolder interface {
	Logs() *vlog.Chain
}

// TestBuildSMCreateFunc_AttachesAuditChainUnconditionally is audit-replicated
// review finding N4: every mvcc/pebble state machine this factory builds
// must carry a non-nil audit.Chain regardless of any per-node configuration,
// because a replica built without one answers protocol.OpAuditAppend with a
// refusal while a sibling replica of the same Raft group that has one
// applies the write -- state divergence within a single group, not a
// degraded feature. There is no flag here to turn this attachment off: that
// is the fix, so this test only has one shape to assert, not a table of
// configurations that toggle it.
func TestBuildSMCreateFunc_AttachesAuditChainUnconditionally(t *testing.T) {
	enc := atrest.New(nil)
	lr, hub := lease.NewLessor(), watch.NewHub()
	t.Cleanup(hub.Close)

	for _, smType := range []string{"mvcc", "pebble"} {
		t.Run(smType, func(t *testing.T) {
			f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: smType, DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
			fn, err := buildSMCreateFunc(f, enc, lr, hub)
			if err != nil {
				t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
			}
			sm := fn(1, 1)
			holder, ok := sm.(logsHolder)
			if !ok {
				t.Fatalf("--raft-sm-type %s state machine %T does not implement logsHolder", smType, sm)
			}
			if holder.Logs() == nil {
				t.Errorf("--raft-sm-type %s state machine built with a nil vlog.Chain attached", smType)
			}
		})
	}
}
