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
	"github.com/jeremyhahn/go-qrdb/pkg/store/storetest"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildSMCreateFunc_EveryStateMachineHasItsOwnAuditChain starts two Raft
// groups on one node from ONE create function, for each state machine
// family, and proves their log registries share nothing: neither the audit
// chain nor a named log.
func TestBuildSMCreateFunc_EveryStateMachineHasItsOwnAuditChain(t *testing.T) {
	for _, smType := range []string{"mvcc", "pebble"} {
		t.Run(smType, func(t *testing.T) {
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{SMType: smType, DataDir: t.TempDir()}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
			createFn, err := buildSMCreateFunc(f, atrest.New(nil), lease.NewLessor(), hub)
			if err != nil {
				t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
			}
			storetest.RequireOwnLogsPerStateMachine(t, createFn)
		})
	}
}
