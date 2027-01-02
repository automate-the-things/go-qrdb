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
	"sync/atomic"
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

// updateHookCatalog runs beforeUpdate before the next Update writes.
type updateHookCatalog struct {
	Catalog
	beforeUpdate func()
}

func (c *updateHookCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if hook := c.beforeUpdate; hook != nil {
		c.beforeUpdate = nil
		hook()
	}
	return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
}

// A follow that meets an update between its two halves -- the setting applied
// here, the record not written yet -- ends without waiting for the record and
// adopts nothing, so it does not take the older record for a change to adopt.
func TestFollowCatalogRecord_AdoptsNothingWhileAnEtcdUpdateIsRecorded(t *testing.T) {
	const bound = 10 * time.Second
	f := newEtcdFollowFixture(t)
	cat := &updateHookCatalog{Catalog: f.cat.Catalog}
	f.mgr.SetCatalog(cat)
	followed := make(chan error, 1)
	cat.beforeUpdate = func() {
		go func() { followed <- f.follow() }()
		select {
		case err := <-followed:
			followed <- err
		case <-time.After(bound):
			t.Error("the follow waited for the update to write the record")
		}
		if f.etcdOn() {
			t.Error("the follow brought back the etcd setting being replaced")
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

// secondGetCatalog answers the second Get after it is armed with second,
// given what the catalog holds; every other Get is the catalog's own.
type secondGetCatalog struct {
	Catalog
	gets   int
	second func(DatabaseMeta) (DatabaseMeta, error)
}

func (c *secondGetCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	meta, err := c.Catalog.Get(ctx, tenantID, name)
	if c.gets++; c.gets != 2 || err != nil {
		return meta, err
	}
	return c.second(meta)
}

// A changed record that names another database when it is read again is
// refused as one read first is: nothing of it reaches this node.
func TestFollowCatalogRecord_RefusesARecordNamingAnotherDatabaseWhenReadAgain(t *testing.T) {
	for name, foreign := range map[string]func(*DatabaseMeta){
		"another name":                     func(meta *DatabaseMeta) { meta.Name = "invoices" },
		"another tenant":                   func(meta *DatabaseMeta) { meta.TenantID = "tenant-b" },
		"another name and its incarnation": func(meta *DatabaseMeta) { meta.Name, meta.Incarnation = "invoices", "another" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newEtcdFollowFixture(t)
			f.record(t, func(meta *DatabaseMeta) { meta.Protocol = ProtocolConfig{MySQL: true} })
			f.mgr.SetCatalog(&secondGetCatalog{Catalog: f.cat, second: func(meta DatabaseMeta) (DatabaseMeta, error) {
				foreign(&meta)
				meta.Dropping = true
				return meta, nil
			}})
			var invalid *InvalidCatalogRecordError
			if err := f.follow(); !errors.As(err, &invalid) {
				t.Errorf("FollowCatalogRecord = %v, want *InvalidCatalogRecordError", err)
			}
			if db, ok := f.mgr.Local("orders", "tenant-a"); !ok || db != f.db {
				t.Fatal("the database was released for a record that names another")
			}
			if !f.etcdOn() || f.db.ProtocolConfig().MySQL || f.db.Dropping() || f.db.obsolete.Load() || len(f.notifications()) != 0 {
				t.Errorf("protocol = %+v, dropping = %v, obsolete = %v, notifications = %d, want nothing changed",
					f.db.ProtocolConfig(), f.db.Dropping(), f.db.obsolete.Load(), len(f.notifications()))
			}
		})
	}
}

// A record read as dropping fences the database here although it cannot be
// read again for its changed settings, or names another database then: the
// fence needs no second read.
func TestFollowCatalogRecord_FencesADroppingRecordNotReadAgain(t *testing.T) {
	for name, second := range map[string]func(DatabaseMeta) (DatabaseMeta, error){
		"read failed": func(DatabaseMeta) (DatabaseMeta, error) { return DatabaseMeta{}, catalogGetFailedError{} },
		"record refused": func(meta DatabaseMeta) (DatabaseMeta, error) {
			meta.Name = "invoices"
			return meta, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newEtcdFollowFixture(t)
			f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd, meta.Dropping = nil, true })
			f.mgr.SetCatalog(&secondGetCatalog{Catalog: f.cat, second: second})
			if err := f.follow(); err == nil {
				t.Error("FollowCatalogRecord = nil, want the second read's failure")
			}
			var dropping *DroppingError
			if _, err := f.mgr.Get("orders"); !errors.As(err, &dropping) {
				t.Errorf("Get of a database being dropped = %v, want *DroppingError", err)
			}
			if !f.etcdOn() || len(f.notifications()) != 0 {
				t.Errorf("etcd on = %v, notifications = %d, want the settings left as they were", f.etcdOn(), len(f.notifications()))
			}
		})
	}
}

// heldUpdateCatalog holds its first Update back until release is closed;
// writing is closed when that Update arrives. Every later Update goes through
// at once, and overtook receives a value when one arrives before release is
// closed.
type heldUpdateCatalog struct {
	Catalog
	updates                    atomic.Int32
	writing, release, overtook chan struct{}
}

func newHeldUpdateCatalog(cat Catalog) *heldUpdateCatalog {
	return &heldUpdateCatalog{
		Catalog:  cat,
		writing:  make(chan struct{}),
		release:  make(chan struct{}),
		overtook: make(chan struct{}, 1),
	}
}

func (c *heldUpdateCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if c.updates.Add(1) == 1 {
		close(c.writing)
		<-c.release
		return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
	}
	select {
	case <-c.release:
	default:
		select {
		case c.overtook <- struct{}{}:
		default:
		}
	}
	return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
}

// While an etcd update's catalog write is held back, a follow returns without
// waiting for it, so the catalog watch goes on to other databases; the update
// adopts the record itself when it ends. Once the write is through, the last update's setting is the one the
// record and this node hold, and a follow keeps it.
func TestFollowCatalogRecord_ReturnsWhileAnEtcdUpdateIsWritten(t *testing.T) {
	const bound = 10 * time.Second
	f := newEtcdFollowFixture(t)
	cat := newHeldUpdateCatalog(f.cat.Catalog)
	f.mgr.SetCatalog(cat)
	update := func(etcd *EtcdConfig) chan error {
		done := make(chan error, 1)
		go func() { done <- f.mgr.UpdateEtcdForTenant(tenantContext("tenant-a"), "orders", etcd) }()
		return done
	}
	disabled := update(&EtcdConfig{})
	<-cat.writing

	followed := make(chan error, 1)
	go func() { followed <- f.follow() }()
	select {
	case err := <-followed:
		if err != nil {
			t.Errorf("FollowCatalogRecord = %v, want nil", err)
		}
	case <-time.After(bound):
		t.Error("the follow waited for the catalog write that was held back")
	}
	if f.etcdOn() {
		t.Error("the follow brought back the etcd setting being replaced")
	}

	// An update made while the first is still written comes after it: its own
	// write does not reach the catalog before the first is released.
	moved := update(&EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:1"})
	select {
	case <-cat.overtook:
		t.Error("the second update reached the catalog before the first was written")
	case err := <-moved:
		t.Errorf("the second update ended (%v) before the first was written", err)
		moved <- err
	case <-time.After(200 * time.Millisecond):
	}
	close(cat.release)
	if err := <-disabled; err != nil {
		t.Errorf("UpdateEtcdForTenant(disabled): %v", err)
	}
	if err := <-moved; err != nil {
		t.Errorf("UpdateEtcdForTenant(moved): %v", err)
	}
	if err := f.follow(); err != nil {
		t.Errorf("FollowCatalogRecord after the updates: %v", err)
	}
	meta, err := cat.Get(context.Background(), "tenant-a", "orders")
	if err != nil {
		t.Fatalf("catalog Get: %v", err)
	}
	for where, cfg := range map[string]*EtcdConfig{"record": meta.Protocol.Etcd, "node": f.db.ProtocolConfig().Etcd} {
		if !etcdEnabled(cfg) || cfg.ListenAddr != "127.0.0.1:1" {
			t.Errorf("etcd setting of the %s = %+v, want the last update's", where, cfg)
		}
	}
}

// An etcd update does not wait for a follow's read of the record, and one
// recorded during that read is kept: the follow reads the record once more.
func TestFollowCatalogRecord_KeepsAnEtcdUpdateRecordedDuringItsSecondRead(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:1"} })
	updated := make(chan error, 1)
	f.mgr.SetCatalog(&secondGetCatalog{Catalog: f.cat, second: func(meta DatabaseMeta) (DatabaseMeta, error) {
		// UpdateEtcd resolves the database without a catalog read, so this
		// update calls the catalog only to write the record and read it back.
		go func() { updated <- f.mgr.UpdateEtcd("orders", &EtcdConfig{}) }()
		select {
		case err := <-updated:
			updated <- err
		case <-time.After(5 * time.Second):
			t.Error("the update waited for the follow's catalog read")
		}
		return meta, nil
	}})
	if err := f.follow(); err != nil {
		t.Errorf("FollowCatalogRecord: %v", err)
	}
	if err := <-updated; err != nil {
		t.Errorf("UpdateEtcd(disabled): %v", err)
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

// The observer is told an adopted setting once the database is in line with
// its record: the fence a drop rolled back through another node is cleared and
// the entry is current, so the listener it starts can resolve the database.
func TestFollowCatalogRecord_TellsTheObserverOnceTheDatabaseIsInLine(t *testing.T) {
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:1"} })
	told := 0
	f.mgr.SetEtcdObserver(func(_, _ string, _ *EtcdConfig) error {
		if told++; told == 1 {
			return nil // the setting held when the observer is set
		}
		if f.db.Dropping() || f.db.obsolete.Load() {
			t.Errorf("observer told while dropping = %v, obsolete = %v, want neither", f.db.Dropping(), f.db.obsolete.Load())
		}
		return nil
	})
	f.db.SetDropping(true)
	f.db.obsolete.Store(true)
	if err := f.follow(); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if told != 2 {
		t.Errorf("observer was told %d settings, want the held one and the adopted one", told)
	}
}

// overtakenCatalog answers every Get whatever its context, and runs overtake
// after each.
type overtakenCatalog struct {
	Catalog
	overtake func()
}

func (c *overtakenCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	meta, err := c.Catalog.Get(context.WithoutCancel(ctx), tenantID, name)
	c.overtake()
	return meta, err
}

// A follow whose every read is overtaken by another change here ends with its
// context instead of reading the record on and on.
func TestFollowCatalogRecord_EndsWithItsContextWhenEveryReadIsOvertaken(t *testing.T) {
	const cancelAt, giveUpAt = 3, 20
	f := newEtcdFollowFixture(t)
	f.record(t, func(meta *DatabaseMeta) { meta.Protocol.Etcd = nil })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gets := 0
	f.mgr.SetCatalog(&overtakenCatalog{Catalog: f.cat, overtake: func() {
		if gets++; gets < giveUpAt {
			f.db.UpdateProtocol(ProtocolConfig{MySQL: gets%2 == 0})
		}
		if gets == cancelAt {
			cancel()
		}
	}})
	if err := f.mgr.FollowCatalogRecord(ctx, "tenant-a", "orders"); !errors.Is(err, context.Canceled) {
		t.Errorf("FollowCatalogRecord = %v after %d reads, want context.Canceled", err, gets)
	}
	if !f.etcdOn() {
		t.Error("an overtaken record was adopted")
	}
}
