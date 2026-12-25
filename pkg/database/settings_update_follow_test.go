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

package database

import (
	"context"
	"errors"
	"testing"
	"time"
)

const (
	settingsTenant = "tenant-a"
	settingsDB     = "orders"
)

// settingsCatalog is a hookCatalog whose Update fails with updateErr when it
// is set, and otherwise runs afterUpdate once, after the record is written
// and before the writer goes on.
type settingsCatalog struct {
	*hookCatalog
	updateErr   error
	afterUpdate func()
}

func (c *settingsCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if c.updateErr != nil {
		return c.updateErr
	}
	err := c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
	if hook := c.afterUpdate; hook != nil {
		c.afterUpdate = nil
		hook()
	}
	return err
}

// errSettingsWrite is settingsCatalog's write failure.
var errSettingsWrite = errors.New("catalog update failed")

// settingsChange is one settings update: the settings a database has before
// it, the update, and the settings it leaves.
type settingsChange struct {
	name         string
	before, want ProtocolConfig
	sqlBefore    *SQLConfig
	sqlWant      *SQLConfig
	update       func(*Manager) error
}

func settingsChanges() []settingsChange {
	on := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"}
	off := &EtcdConfig{Enabled: false}
	pessimistic := &SQLConfig{Concurrency: ConcurrencyPessimistic}
	etcd := func(cfg *EtcdConfig) func(*Manager) error {
		return func(m *Manager) error { return m.UpdateEtcdForTenant(tenantContext(settingsTenant), settingsDB, cfg) }
	}
	protocol := func(cfg ProtocolConfig) func(*Manager) error {
		return func(m *Manager) error {
			return m.UpdateProtocolForTenant(tenantContext(settingsTenant), settingsDB, cfg)
		}
	}
	sql := func(cfg *SQLConfig) func(*Manager) error {
		return func(m *Manager) error { return m.UpdateSQLForTenant(tenantContext(settingsTenant), settingsDB, cfg) }
	}
	both := ProtocolConfig{MySQL: true, PostgreSQL: true}
	return []settingsChange{
		{name: "etcd enable", want: ProtocolConfig{Etcd: on}, update: etcd(on)},
		{name: "etcd disable", before: ProtocolConfig{Etcd: on}, want: ProtocolConfig{Etcd: off}, update: etcd(off)},
		{name: "sql protocols enable", want: both, update: protocol(both)},
		{name: "sql protocols disable", before: both, update: protocol(ProtocolConfig{})},
		{name: "sql settings set", sqlWant: pessimistic, update: sql(pessimistic)},
		{name: "sql settings cleared", sqlBefore: pessimistic, update: sql(nil)},
	}
}

// settingsFixture is a manager holding one raft database open.
type settingsFixture struct {
	mgr *Manager
	cat *settingsCatalog
	db  *Database
	// observed holds, for each call of the etcd observer, the setting the
	// database held then: what the server's observer applies.
	observed []*EtcdConfig
}

func newSettingsFixture(t *testing.T, change settingsChange) *settingsFixture {
	t.Helper()
	f := &settingsFixture{cat: &settingsCatalog{hookCatalog: newHookCatalog(t)}, mgr: NewManager(nil, t.TempDir())}
	f.mgr.SetCatalog(f.cat)
	f.mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = f.mgr.Close() })
	cfg := validMemoryConfig(settingsDB)
	cfg.Backend = BackendRaft
	cfg.Protocol = change.before
	cfg.SQL = change.sqlBefore
	db, err := f.mgr.CreateForTenant(tenantContext(settingsTenant), cfg)
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	f.db = db
	f.mgr.SetEtcdObserver(func(tenantID, name string, _ *EtcdConfig) error {
		var held *EtcdConfig
		if cur, ok := f.mgr.Local(name, tenantID); ok {
			held = cur.ProtocolConfig().Etcd
		}
		f.observed = append(f.observed, held)
		return nil
	})
	f.observed = nil
	return f
}

// assertSettings checks the settings the open database and its catalog
// record hold.
func (f *settingsFixture) assertSettings(t *testing.T, protocol ProtocolConfig, sqlCfg *SQLConfig) {
	t.Helper()
	if got := f.db.ProtocolConfig(); !sameProtocol(got, protocol) {
		t.Errorf("database protocol = %+v (etcd %+v), want %+v (etcd %+v)", got, got.Etcd, protocol, protocol.Etcd)
	}
	if got := f.db.SQLConfig(); !sameSQL(got, sqlCfg) {
		t.Errorf("database SQL settings = %+v, want %+v", got, sqlCfg)
	}
	meta := catalogRecord(t, f.mgr, settingsTenant, settingsDB)
	if !sameProtocol(meta.Protocol, protocol) || !sameSQL(meta.SQL, sqlCfg) {
		t.Errorf("record = %+v (etcd %+v) sql %+v, want %+v (etcd %+v) sql %+v",
			meta.Protocol, meta.Protocol.Etcd, meta.SQL, protocol, protocol.Etcd, sqlCfg)
	}
}

// remoteUpdate writes the settings to the record as another node would.
func (f *settingsFixture) remoteUpdate(t *testing.T, protocol ProtocolConfig, sqlCfg *SQLConfig) {
	t.Helper()
	if err := f.cat.Catalog.Update(context.Background(), settingsTenant, settingsDB, f.db.Incarnation(), func(meta *DatabaseMeta) error {
		meta.Protocol = protocol
		meta.SQL = sqlCfg
		return nil
	}); err != nil {
		t.Errorf("remote update: %v", err)
	}
}

// TestSettingsUpdate_NotUndoneByAConcurrentFollow holds each path that adopts
// a catalog record between its read of the record and the adoption, runs a
// settings update to its end, and lets the path go on: the database and the
// etcd observer keep the updated setting (go-qrdb#3183).
func TestSettingsUpdate_NotUndoneByAConcurrentFollow(t *testing.T) {
	ctx := tenantContext(settingsTenant)
	afterGet := func(c *settingsCatalog, hook func()) { c.afterGet = hook }
	afterList := func(c *settingsCatalog, hook func()) { c.afterList = hook }
	follows := []struct {
		name string
		hold func(*settingsCatalog, func())
		run  func(*Manager) error
	}{
		{"FollowCatalogRecord", afterGet, func(m *Manager) error {
			return m.FollowCatalogRecord(ctx, settingsTenant, settingsDB)
		}},
		{"FollowCatalog", afterList, func(m *Manager) error { return m.FollowCatalog(ctx) }},
		{"access", afterGet, func(m *Manager) error {
			_, err := m.GetForTenant(ctx, settingsDB)
			return err
		}},
		{"listing", afterList, func(m *Manager) error {
			_, err := m.ListForTenant(ctx)
			return err
		}},
	}
	for _, follow := range follows {
		for _, change := range settingsChanges() {
			t.Run(follow.name+"/"+change.name, func(t *testing.T) {
				f := newSettingsFixture(t, change)
				updated := false
				follow.hold(f.cat, func() {
					updated = true
					if err := change.update(f.mgr); err != nil {
						t.Errorf("update: %v", err)
					}
				})
				if err := follow.run(f.mgr); err != nil {
					t.Fatalf("%s: %v", follow.name, err)
				}
				if !updated {
					t.Fatal("the update did not run between the read and the adoption")
				}
				f.assertSettings(t, change.want, change.sqlWant)
				if sameEtcd(change.before.Etcd, change.want.Etcd) {
					if len(f.observed) != 0 {
						t.Errorf("etcd observer called %d times for an unchanged etcd setting", len(f.observed))
					}
					return
				}
				if len(f.observed) != 1 || !sameEtcd(f.observed[0], change.want.Etcd) {
					t.Errorf("etcd observer applied %+v, want the updated setting once", f.observed)
				}
			})
		}
	}
}

// TestSettingsUpdate_RemoteChangeDuringItsWriteIsFollowed: another node puts
// the old settings back after this node's update wrote the record and before
// the update set them in memory. The follow of that change finds memory still
// holding the old settings; it must not take that for being in line with the
// record, which the update is about to leave behind.
func TestSettingsUpdate_RemoteChangeDuringItsWriteIsFollowed(t *testing.T) {
	for _, change := range settingsChanges() {
		t.Run(change.name, func(t *testing.T) {
			f := newSettingsFixture(t, change)
			followed := make(chan error, 1)
			f.cat.afterUpdate = func() {
				f.remoteUpdate(t, change.before, change.sqlBefore)
				go func() {
					followed <- f.mgr.FollowCatalogRecord(context.Background(), settingsTenant, settingsDB)
				}()
				// The follow either ends here, having decided too early, or
				// waits for the update.
				select {
				case err := <-followed:
					followed <- err
				case <-time.After(100 * time.Millisecond):
				}
			}
			// The observer is not under test, and the follow and the update
			// call it from two goroutines.
			f.mgr.SetEtcdObserver(nil)
			if err := change.update(f.mgr); err != nil {
				t.Fatalf("update: %v", err)
			}
			if err := <-followed; err != nil {
				t.Fatalf("FollowCatalogRecord: %v", err)
			}
			f.assertSettings(t, change.before, change.sqlBefore)
		})
	}
}

// TestSettingsUpdate_FailedWriteLeavesTheRecordedSetting: an update whose
// record write fails returns the failure, changes nothing in memory and tells
// the observer nothing.
func TestSettingsUpdate_FailedWriteLeavesTheRecordedSetting(t *testing.T) {
	for _, change := range settingsChanges() {
		t.Run(change.name, func(t *testing.T) {
			f := newSettingsFixture(t, change)
			f.cat.updateErr = errSettingsWrite
			if err := change.update(f.mgr); !errors.Is(err, errSettingsWrite) {
				t.Fatalf("update = %v, want the write failure", err)
			}
			f.assertSettings(t, change.before, change.sqlBefore)
			if len(f.observed) != 0 {
				t.Errorf("etcd observer called %d times for a failed update", len(f.observed))
			}
		})
	}
}

// TestSettingsUpdate_RemoteChangeIsFollowed: a change another node writes
// after an update through this node is adopted by the next follow, and the
// observer is told of a changed etcd setting.
func TestSettingsUpdate_RemoteChangeIsFollowed(t *testing.T) {
	for _, change := range settingsChanges() {
		t.Run(change.name, func(t *testing.T) {
			f := newSettingsFixture(t, change)
			if err := change.update(f.mgr); err != nil {
				t.Fatalf("update: %v", err)
			}
			f.observed = nil
			f.remoteUpdate(t, change.before, change.sqlBefore)
			if err := f.mgr.FollowCatalogRecord(context.Background(), settingsTenant, settingsDB); err != nil {
				t.Fatalf("FollowCatalogRecord: %v", err)
			}
			f.assertSettings(t, change.before, change.sqlBefore)
			if sameEtcd(change.before.Etcd, change.want.Etcd) {
				return
			}
			if len(f.observed) != 1 || !sameEtcd(f.observed[0], change.before.Etcd) {
				t.Errorf("etcd observer applied %+v, want the other node's setting once", f.observed)
			}
		})
	}
}

// TestSettingsAdoption_RecordChangedSinceItsRead covers what an adoption finds
// when it reads the record again: one it cannot read, or that names another
// database, fails the follow and changes nothing; one that is gone or was
// replaced releases the entry.
func TestSettingsAdoption_RecordChangedSinceItsRead(t *testing.T) {
	change := settingsChanges()[0]
	ctx := context.Background()
	hold := func(t *testing.T, then func(*settingsFixture)) (*settingsFixture, error) {
		t.Helper()
		f := newSettingsFixture(t, change)
		f.cat.afterGet = func() {
			if err := change.update(f.mgr); err != nil {
				t.Errorf("update: %v", err)
			}
			then(f)
		}
		return f, f.mgr.FollowCatalogRecord(ctx, settingsTenant, settingsDB)
	}
	removeRecord := func(t *testing.T, f *settingsFixture) {
		t.Helper()
		if err := f.cat.Catalog.Delete(ctx, settingsTenant, settingsDB, f.db.Incarnation(), ""); err != nil {
			t.Errorf("catalog Delete: %v", err)
		}
	}

	t.Run("unreadable", func(t *testing.T) {
		f, err := hold(t, func(f *settingsFixture) { f.cat.getErr = catalogGetFailedError{} })
		if !errors.Is(err, catalogGetFailedError{}) {
			t.Fatalf("FollowCatalogRecord = %v, want the read failure", err)
		}
		f.cat.getErr = nil
		f.assertSettings(t, change.want, change.sqlWant)
	})
	t.Run("names another database", func(t *testing.T) {
		f, err := hold(t, func(f *settingsFixture) {
			if err := f.cat.Catalog.Update(ctx, settingsTenant, settingsDB, f.db.Incarnation(), func(meta *DatabaseMeta) error {
				meta.TenantID = "tenant-b"
				return nil
			}); err != nil {
				t.Errorf("catalog Update: %v", err)
			}
		})
		var invalid *InvalidCatalogRecordError
		if !errors.As(err, &invalid) {
			t.Fatalf("FollowCatalogRecord = %v, want *InvalidCatalogRecordError", err)
		}
		f.assertSettings(t, change.want, change.sqlWant)
	})
	t.Run("gone", func(t *testing.T) {
		f, _ := hold(t, func(f *settingsFixture) { removeRecord(t, f) })
		if _, ok := f.mgr.Local(settingsDB, settingsTenant); ok {
			t.Fatal("the database whose record is gone is still open")
		}
	})
	t.Run("replaced", func(t *testing.T) {
		f, _ := hold(t, func(f *settingsFixture) {
			next := catalogRecord(t, f.mgr, settingsTenant, settingsDB)
			next.Incarnation = "successor"
			removeRecord(t, f)
			if err := f.cat.Create(ctx, next); err != nil {
				t.Errorf("catalog Create: %v", err)
			}
		})
		if cur, ok := f.mgr.Local(settingsDB, settingsTenant); ok && cur == f.db {
			t.Fatal("the replaced incarnation is still open")
		}
	})
}
