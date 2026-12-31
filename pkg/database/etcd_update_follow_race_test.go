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

package database

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// The tests below cover go-qrdb#3830: a reconcile acts on a catalog record
// read a moment before, and an etcd update on this node can be recorded in
// between. The record it read is then the older one, and must not bring the
// replaced setting back.

// etcdFollowFixture is a manager over a hookCatalog, holding tenant-a's raft
// database "orders" with etcd on, and every etcd setting its observer is told.
type etcdFollowFixture struct {
	mgr *Manager
	cat *hookCatalog
	db  *Database

	mu   sync.Mutex
	told []*EtcdConfig
}

func newEtcdFollowFixture(t *testing.T) *etcdFollowFixture {
	t.Helper()
	f := &etcdFollowFixture{cat: newHookCatalog(t), mgr: NewManager(nil, t.TempDir())}
	f.mgr.SetCatalog(f.cat)
	f.mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = f.mgr.Close() })
	db, err := f.mgr.CreateForTenant(tenantContext("tenant-a"), DatabaseConfig{
		Name:     "orders",
		Backend:  BackendRaft,
		Protocol: ProtocolConfig{Etcd: &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"}},
	})
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	f.db = db
	f.mgr.SetEtcdObserver(func(_, _ string, cfg *EtcdConfig) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.told = append(f.told, cfg)
		return nil
	})
	f.told = nil
	return f
}

func (f *etcdFollowFixture) follow() error {
	return f.mgr.FollowCatalogRecord(context.Background(), "tenant-a", "orders")
}

// record rewrites the catalog record as another node does: this node's entry
// is not touched.
func (f *etcdFollowFixture) record(t *testing.T, set func(*DatabaseMeta)) {
	t.Helper()
	if err := f.cat.Catalog.Update(context.Background(), "tenant-a", "orders", f.db.Incarnation(), func(meta *DatabaseMeta) error {
		set(meta)
		return nil
	}); err != nil {
		t.Errorf("catalog Update: %v", err)
	}
}

// etcdOn reports whether the database applies an enabled etcd setting here.
func (f *etcdFollowFixture) etcdOn() bool { return etcdEnabled(f.db.ProtocolConfig().Etcd) }

func etcdEnabled(cfg *EtcdConfig) bool { return cfg != nil && cfg.Enabled }

// notifications returns the settings the observer was told, in order.
func (f *etcdFollowFixture) notifications() []*EtcdConfig {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*EtcdConfig(nil), f.told...)
}

// An update recorded after the follow read the record is kept: the follow
// neither brings the enabled setting back nor tells the observer of it.
func TestFollowCatalogRecord_KeepsAnEtcdUpdateRecordedAfterItsRead(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.cat.afterGet = func() {
		if err := f.mgr.UpdateEtcdForTenant(tenantContext("tenant-a"), "orders", &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcdForTenant(disabled): %v", err)
		}
	}
	if err := f.follow(); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if f.etcdOn() {
		t.Error("the follow brought back the etcd setting the update replaced")
	}
	told := f.notifications()
	if len(told) != 1 || etcdEnabled(told[0]) {
		t.Errorf("observer was told %d settings %+v, want the update's disabled one alone", len(told), told)
	}
}

// updateHookCatalog runs beforeUpdate before the next Update writes, and
// reports every Get it serves on gets.
type updateHookCatalog struct {
	Catalog
	beforeUpdate func()
	gets         chan struct{}
}

func (c *updateHookCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if hook := c.beforeUpdate; hook != nil {
		c.beforeUpdate = nil
		hook()
	}
	return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
}

func (c *updateHookCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	meta, err := c.Catalog.Get(ctx, tenantID, name)
	c.gets <- struct{}{}
	return meta, err
}

// A follow that meets an update between its two halves -- the setting applied
// here, the record not written yet -- waits for the record before it reads it
// again, so it does not take the older record for a change to adopt.
func TestFollowCatalogRecord_WaitsForAnEtcdUpdateBeingRecorded(t *testing.T) {
	f := newEtcdFollowFixture(t)
	cat := &updateHookCatalog{Catalog: f.cat.Catalog, gets: make(chan struct{}, 16)}
	f.mgr.SetCatalog(cat)
	followed := make(chan error, 1)
	cat.beforeUpdate = func() {
		for len(cat.gets) > 0 { // the update's own lookup
			<-cat.gets
		}
		go func() { followed <- f.follow() }()
		<-cat.gets
		select {
		case <-cat.gets:
			t.Error("the follow read the record again before the update wrote it")
		case err := <-followed:
			t.Errorf("the follow ended (%v) before the update wrote the record", err)
			followed <- err
		case <-time.After(200 * time.Millisecond):
		}
	}
	if err := f.mgr.UpdateEtcdForTenant(tenantContext("tenant-a"), "orders", &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcdForTenant(disabled): %v", err)
	}
	if err := <-followed; err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if f.etcdOn() {
		t.Error("the follow brought back the etcd setting the update replaced")
	}
	for _, cfg := range f.notifications() {
		if etcdEnabled(cfg) {
			t.Errorf("observer was told the replaced setting %+v", cfg)
		}
	}
}

// A changed record that cannot be read again changes nothing and is the
// follow's error, so the catalog watch retries it; the retry adopts it.
func TestFollowCatalogRecord_ChangedRecordNotReadAgainIsReturned(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = nil })
	f.cat.afterGet = func() { f.cat.getErr = catalogGetFailedError{} }
	if err := f.follow(); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalogRecord = %v, want the catalog read failure", err)
	}
	if !f.etcdOn() || len(f.notifications()) != 0 {
		t.Fatalf("etcd on = %v, notifications = %d after a failed follow, want the setting left as it was", f.etcdOn(), len(f.notifications()))
	}

	f.cat.getErr = nil
	if err := f.follow(); err != nil {
		t.Fatalf("FollowCatalogRecord again: %v", err)
	}
	if told := f.notifications(); f.etcdOn() || len(told) != 1 || etcdEnabled(told[0]) {
		t.Fatalf("etcd on = %v, notifications = %+v after the retry, want the record's disabled setting", f.etcdOn(), told)
	}
}

// A changed record that is gone when it is read again releases the database,
// as a record found gone at the first read does.
func TestFollowCatalogRecord_ChangedRecordGoneWhenReadAgain(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = nil })
	f.cat.afterGet = func() {
		if err := f.cat.Catalog.Delete(context.Background(), "tenant-a", "orders", f.db.Incarnation(), ""); err != nil {
			t.Errorf("catalog Delete: %v", err)
		}
	}
	if err := f.follow(); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if told := f.notifications(); len(told) != 1 || told[0] != nil {
		t.Errorf("observer was told %+v, want the release's nil setting alone", told)
	}
	if _, ok := f.mgr.Local("orders", "tenant-a"); ok {
		t.Fatal("a database whose record is gone was kept")
	}
}

// A changed record that a drop fenced by the time it is read again fences the
// database here, and starts no listener for it.
func TestFollowCatalogRecord_ChangedRecordDroppingWhenReadAgain(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:1"} })
	f.cat.afterGet = func() { f.record(t, func(meta *DatabaseMeta) { meta.Dropping = true }) }
	if err := f.follow(); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if !f.db.Dropping() {
		t.Error("the database is not fenced although its record is dropping")
	}
	if told := f.notifications(); len(told) != 0 {
		t.Errorf("observer was told %+v for a dropping database, want nothing", told)
	}
}
