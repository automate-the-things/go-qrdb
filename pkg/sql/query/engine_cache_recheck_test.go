//go:build qrdb_sql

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

package query

import (
	"bytes"
	"runtime"
	"testing"

	sqle "github.com/dolthub/go-mysql-server"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestEngineFor_RecheckUnderLockReturnsEnginePublishedWhileWaiting drives
// engineFor's re-check under buildMu deterministically: a caller that missed
// the lock-free read and is parked on buildMu must return the engine another
// builder published meanwhile, not build a second one. The concurrent cache
// test reaches this branch only when the scheduler interleaves its goroutines.
func TestEngineFor_RecheckUnderLockReturnsEnginePublishedWhileWaiting(t *testing.T) {
	svc, ok := NewService(newMockKV(), &mockDB{getFn: kvDB}).(*sqlService)
	if !ok {
		t.Fatal("NewService did not return a *sqlService")
	}
	key := engineKey{tenant: tenantid.System, db: "testdb"}
	prov := provider.NewProvider("testdb", svc.kvSvc)
	published := engine.New(engine.Config{Provider: prov})

	svc.buildMu.Lock()
	got := make(chan *sqle.Engine, 1)
	go func() { got <- svc.engineFor(key, prov) }()
	waitForEngineForOnBuildMu(t)

	m := map[engineKey]*sqle.Engine{key: published}
	svc.engines.Store(&m)
	svc.buildMu.Unlock()

	if eng := <-got; eng != published {
		t.Fatal("engineFor built a second engine instead of returning the one published while it waited on buildMu")
	}
	if n := len(*svc.engines.Load()); n != 1 {
		t.Fatalf("cache has %d entries, want 1", n)
	}
}

// waitForEngineForOnBuildMu returns once a goroutine in engineFor is parked
// on a sync.Mutex, that is, past the lock-free read and waiting on buildMu.
func waitForEngineForOnBuildMu(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		for _, g := range bytes.Split(buf[:n], []byte("\n\n")) {
			if bytes.Contains(g, []byte("[sync.Mutex.Lock")) && bytes.Contains(g, []byte(".engineFor(")) {
				return
			}
		}
		runtime.Gosched()
	}
}
