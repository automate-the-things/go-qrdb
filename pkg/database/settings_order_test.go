package database

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// settingsOrderTenant and settingsOrderDB name the database the tests of this
// file update.
const (
	settingsOrderTenant = "tenant-a"
	settingsOrderDB     = "orders"
)

// updateHookCatalog is a hookCatalog whose Update runs beforeUpdate, once,
// before the record is written and afterUpdate, once, after it is, and fails
// with updateErr, writing nothing, when that is set.
type updateHookCatalog struct {
	*hookCatalog
	beforeUpdate func()
	afterUpdate  func()
	updateErr    error
}

var _ Catalog = (*updateHookCatalog)(nil)

func (c *updateHookCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if c.updateErr != nil {
		return c.updateErr
	}
	if hook := c.beforeUpdate; hook != nil {
		c.beforeUpdate = nil
		hook()
	}
	err := c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
	if hook := c.afterUpdate; hook != nil {
		c.afterUpdate = nil
		hook()
	}
	return err
}

// catalogUpdateFailedError is updateHookCatalog's write failure.
type catalogUpdateFailedError struct{}

func (catalogUpdateFailedError) Error() string { return "catalog update failed" }

// settingsOrderEtcd is the etcd setting the database is created with.
func settingsOrderEtcd() *EtcdConfig {
	return &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"}
}

// newSettingsOrderNodes returns two nodes over one catalog that both hold the
// database open, created with etcd enabled, and the catalog node a reads
// through.
func newSettingsOrderNodes(t *testing.T) (a, b *Manager, cat *updateHookCatalog) {
	t.Helper()
	a = newTestManager(t)
	t.Cleanup(func() { _ = a.Close() })
	inner, err := a.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	cat = &updateHookCatalog{hookCatalog: &hookCatalog{Catalog: inner}}
	a.SetCatalog(cat)

	cfg := validMemoryConfig(settingsOrderDB)
	cfg.Backend = BackendRaft
	cfg.Protocol = ProtocolConfig{Etcd: settingsOrderEtcd()}
	if _, err := a.CreateForTenant(tenantContext(settingsOrderTenant), cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	b = NewManager(nil, t.TempDir())
	b.SetCatalog(inner)
	t.Cleanup(func() { _ = b.Close() })
	if _, err := b.GetOwned(settingsOrderDB, settingsOrderTenant); err != nil {
		t.Fatalf("GetOwned on node b: %v", err)
	}
	return a, b, cat
}

// assertSettings requires m's open entry and the catalog record to hold want
// and wantSQL.
func assertSettings(t *testing.T, m *Manager, want ProtocolConfig, wantSQL *SQLConfig) {
	t.Helper()
	db, ok := m.Local(settingsOrderDB, settingsOrderTenant)
	if !ok {
		t.Fatal("the database is not open on the node")
	}
	record := catalogRecord(t, m, settingsOrderTenant, settingsOrderDB)
	if !sameProtocol(record.Protocol, want) || !sameSQL(record.SQL, wantSQL) {
		t.Fatalf("catalog record holds %+v (etcd %+v), sql %+v; want %+v (etcd %+v), sql %+v",
			record.Protocol, record.Protocol.Etcd, record.SQL, want, want.Etcd, wantSQL)
	}
	if got := db.ProtocolConfig(); !sameProtocol(got, want) {
		t.Fatalf("node applies %+v (etcd %+v), want the recorded %+v (etcd %+v)", got, got.Etcd, want, want.Etcd)
	}
	if got := db.SQLConfig(); !sameSQL(got, wantSQL) {
		t.Fatalf("node applies sql %+v, want the recorded %+v", got, wantSQL)
	}
}

// settingsUpdate is one settings update and what the database holds after it.
type settingsUpdate struct {
	name     string
	run      func(*Manager) error
	protocol ProtocolConfig
	sql      *SQLConfig
}

func settingsUpdates() []settingsUpdate {
	return []settingsUpdate{
		{
			name: "protocol",
			run: func(m *Manager) error {
				return m.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true, PostgreSQL: true})
			},
			protocol: ProtocolConfig{MySQL: true, PostgreSQL: true, Etcd: settingsOrderEtcd()},
		},
		{
			name:     "etcd",
			run:      func(m *Manager) error { return m.UpdateEtcd(settingsOrderDB, &EtcdConfig{}) },
			protocol: ProtocolConfig{Etcd: &EtcdConfig{}},
		},
		{
			name: "sql",
			run: func(m *Manager) error {
				return m.UpdateSQL(settingsOrderDB, &SQLConfig{Concurrency: ConcurrencyPessimistic})
			},
			protocol: ProtocolConfig{Etcd: settingsOrderEtcd()},
			sql:      &SQLConfig{Concurrency: ConcurrencyPessimistic},
		},
	}
}

// settingsReader is one path that reads the record and reconciles the entry
// with it.
type settingsReader struct {
	name string
	list bool // reads with ListTenant, not Get
	run  func(*Manager) error
}

func settingsReaders() []settingsReader {
	return []settingsReader{
		{name: "follow", run: func(m *Manager) error {
			return m.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB)
		}},
		{name: "resolve", run: func(m *Manager) error {
			_, err := m.GetOwned(settingsOrderDB, settingsOrderTenant)
			return err
		}},
		{name: "list", list: true, run: func(m *Manager) error {
			_, err := m.ListForTenant(tenantContext(settingsOrderTenant))
			return err
		}},
		{name: "follow all", list: true, run: func(m *Manager) error {
			return m.FollowCatalog(context.Background())
		}},
	}
}

// holdRead runs hook once, after r's catalog read has its record and before r
// acts on it.
func (r settingsReader) holdRead(cat *updateHookCatalog, hook func()) {
	if r.list {
		cat.afterList = hook
		return
	}
	cat.afterGet = hook
}

// TestSettingsUpdate_NotUndoneByARecordReadBeforeIt: a reader of the catalog
// record is held between its read and its adoption while a settings update on
// the same node runs to its end. The node keeps the update, and its etcd
// observer is never told of the setting the update replaced (go-qrdb#3111).
func TestSettingsUpdate_NotUndoneByARecordReadBeforeIt(t *testing.T) {
	for _, reader := range settingsReaders() {
		for _, update := range settingsUpdates() {
			t.Run(reader.name+"/"+update.name, func(t *testing.T) {
				a, _, cat := newSettingsOrderNodes(t)
				var seen []*EtcdConfig
				a.SetEtcdObserver(func(_, _ string, cfg *EtcdConfig) error {
					seen = append(seen, cfg)
					return nil
				})
				ran := false
				reader.holdRead(cat, func() {
					ran = true
					if err := update.run(a); err != nil {
						t.Errorf("update: %v", err)
					}
					seen = nil
				})
				if err := reader.run(a); err != nil {
					t.Fatalf("reader: %v", err)
				}
				if !ran {
					t.Fatal("the update did not run inside the read")
				}
				assertSettings(t, a, update.protocol, update.sql)
				if len(seen) != 0 {
					t.Fatalf("etcd observer called %d times after the update, first with %+v; want none", len(seen), seen[0])
				}
			})
		}
	}
}

// TestSettingsUpdate_NotUndoneByAReadDuringItsWrite: a reader that runs whole
// while the update is writing its record finds the older record, and the
// update still stands on the node once it returns.
func TestSettingsUpdate_NotUndoneByAReadDuringItsWrite(t *testing.T) {
	for _, reader := range settingsReaders() {
		for _, update := range settingsUpdates() {
			t.Run(reader.name+"/"+update.name, func(t *testing.T) {
				a, _, cat := newSettingsOrderNodes(t)
				cat.beforeUpdate = func() {
					if err := reader.run(a); err != nil {
						t.Errorf("reader: %v", err)
					}
				}
				if err := update.run(a); err != nil {
					t.Fatalf("update: %v", err)
				}
				assertSettings(t, a, update.protocol, update.sql)
			})
		}
	}
}

// TestSettingsUpdate_KeepsANewerRecordAdoptedDuringIt: another node's update
// lands, and is adopted here, between this node's record write and its return.
// The older update does not replace the newer one on the node.
func TestSettingsUpdate_KeepsANewerRecordAdoptedDuringIt(t *testing.T) {
	a, b, cat := newSettingsOrderNodes(t)
	moved := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	cat.afterUpdate = func() {
		if err := b.UpdateEtcd(settingsOrderDB, moved); err != nil {
			t.Errorf("UpdateEtcd on node b: %v", err)
		}
		if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
			t.Errorf("FollowCatalogRecord on node a: %v", err)
		}
	}
	if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcd on node a: %v", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: moved}, nil)
}

// TestFollowCatalogRecord_AdoptsAnotherNodesSettingAroundALocalUpdate: a read
// held across a local update is not dropped but made again, so a setting
// another node wrote meanwhile is adopted by the same follow.
func TestFollowCatalogRecord_AdoptsAnotherNodesSettingAroundALocalUpdate(t *testing.T) {
	a, b, cat := newSettingsOrderNodes(t)
	pess := &SQLConfig{Concurrency: ConcurrencyPessimistic}
	cat.afterGet = func() {
		if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcd on node a: %v", err)
		}
		if err := b.UpdateSQL(settingsOrderDB, pess); err != nil {
			t.Errorf("UpdateSQL on node b: %v", err)
		}
	}
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: &EtcdConfig{}}, pess)
}

// TestFollowCatalogRecord_OlderReadLosesToAReadThatConfirmedTheEntry: a read
// held across another node's change back to the setting this node applies, and
// across a lookup that confirmed that setting, does not bring the setting in
// between back.
func TestFollowCatalogRecord_OlderReadLosesToAReadThatConfirmedTheEntry(t *testing.T) {
	a, b, cat := newSettingsOrderNodes(t)
	if err := b.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcd(disabled) on node b: %v", err)
	}
	cat.afterGet = func() {
		if err := b.UpdateEtcd(settingsOrderDB, settingsOrderEtcd()); err != nil {
			t.Errorf("UpdateEtcd(enabled) on node b: %v", err)
		}
		if _, err := a.GetOwned(settingsOrderDB, settingsOrderTenant); err != nil {
			t.Errorf("GetOwned on node a: %v", err)
		}
	}
	notified := 0
	a.SetEtcdObserver(func(_, _ string, _ *EtcdConfig) error { notified++; return nil })
	notified = 0
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: settingsOrderEtcd()}, nil)
	if notified != 0 {
		t.Fatalf("etcd observer called %d times, want 0", notified)
	}
}

// TestFollowCatalogRecord_OlderReadDoesNotReplaceTheRecordAnOpenRead: a read
// held while the database is opened here from a newer record does not put the
// older one back on the entry the open stored.
func TestFollowCatalogRecord_OlderReadDoesNotReplaceTheRecordAnOpenRead(t *testing.T) {
	_, b, cat := newSettingsOrderNodes(t)
	c := NewManager(nil, t.TempDir())
	c.SetCatalog(cat)
	t.Cleanup(func() { _ = c.Close() })
	cat.afterGet = func() {
		if err := b.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcd on node b: %v", err)
		}
		if _, err := c.Open(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
			t.Errorf("Open on node c: %v", err)
		}
	}
	if err := c.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	assertSettings(t, c, ProtocolConfig{Etcd: &EtcdConfig{}}, nil)
}

// TestUpdateProtocol_FollowsTheEtcdSettingItsRecordHolds: a protocol update
// writes over a record another node set etcd in; the node applies the whole
// record it wrote, and tells its observer of the etcd setting it adopted.
func TestUpdateProtocol_FollowsTheEtcdSettingItsRecordHolds(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	var seen []*EtcdConfig
	a.SetEtcdObserver(func(_, _ string, cfg *EtcdConfig) error { seen = append(seen, cfg); return nil })
	seen = nil
	if err := b.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcd on node b: %v", err)
	}
	if err := a.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true}); err != nil {
		t.Fatalf("UpdateProtocol on node a: %v", err)
	}
	assertSettings(t, a, ProtocolConfig{MySQL: true, Etcd: &EtcdConfig{}}, nil)
	if len(seen) != 1 || !sameEtcd(seen[0], &EtcdConfig{}) {
		t.Fatalf("etcd observer saw %+v, want the disabled setting once", seen)
	}
}

// TestSettingsUpdate_FailedRecordWriteLeavesTheRecordedSetting: an update
// whose record write fails returns the failure, and the node stays on the
// setting the record holds, its etcd observer untold.
func TestSettingsUpdate_FailedRecordWriteLeavesTheRecordedSetting(t *testing.T) {
	for _, update := range settingsUpdates() {
		t.Run(update.name, func(t *testing.T) {
			a, _, cat := newSettingsOrderNodes(t)
			notified := 0
			a.SetEtcdObserver(func(_, _ string, _ *EtcdConfig) error { notified++; return nil })
			notified = 0
			cat.updateErr = catalogUpdateFailedError{}
			if err := update.run(a); !errors.Is(err, catalogUpdateFailedError{}) {
				t.Fatalf("update = %v, want the record write's failure", err)
			}
			assertSettings(t, a, ProtocolConfig{Etcd: settingsOrderEtcd()}, nil)
			if notified != 0 {
				t.Fatalf("etcd observer called %d times, want 0", notified)
			}
		})
	}
}

// TestFollowCatalogRecord_SecondReadFails: a follow whose record is older than
// a local update reads it again; when that read fails the follow returns the
// failure, for its caller to retry, and the update stands.
func TestFollowCatalogRecord_SecondReadFails(t *testing.T) {
	a, _, cat := newSettingsOrderNodes(t)
	cat.afterGet = func() {
		if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcd: %v", err)
		}
		cat.getErr = catalogGetFailedError{}
	}
	err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB)
	cat.getErr = nil
	if !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalogRecord = %v, want the second read's failure", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: &EtcdConfig{}}, nil)
}

// TestFollowCatalogRecord_StopsWhenItsContextEnds: a follow that has to read
// the record again does not outlive its context.
func TestFollowCatalogRecord_StopsWhenItsContextEnds(t *testing.T) {
	a, _, cat := newSettingsOrderNodes(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cat.afterGet = func() {
		if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcd: %v", err)
		}
		cancel()
	}
	if err := a.FollowCatalogRecord(ctx, settingsOrderTenant, settingsOrderDB); !errors.Is(err, context.Canceled) {
		t.Fatalf("FollowCatalogRecord = %v, want context.Canceled", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: &EtcdConfig{}}, nil)
}

// TestFollowCatalogRecord_SecondReadFindsTheRecordGone: the second read finds
// no record, so the entry is released as a first read would have released it.
func TestFollowCatalogRecord_SecondReadFindsTheRecordGone(t *testing.T) {
	a, _, cat := newSettingsOrderNodes(t)
	db, _ := a.Local(settingsOrderDB, settingsOrderTenant)
	cat.afterGet = func() {
		if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
			t.Errorf("UpdateEtcd: %v", err)
		}
		if err := cat.Delete(context.Background(), settingsOrderTenant, settingsOrderDB, db.Incarnation(), ""); err != nil {
			t.Errorf("Delete: %v", err)
		}
	}
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if _, ok := a.Local(settingsOrderDB, settingsOrderTenant); ok {
		t.Fatal("the entry of a record that is gone was kept")
	}
}

// TestSettingsUpdate_SecondReadRefusals: an update overtaken by a follow reads
// the record it wrote again. A read that fails, and a record that is gone by
// then, are the caller's error.
func TestSettingsUpdate_SecondReadRefusals(t *testing.T) {
	for _, update := range settingsUpdates() {
		t.Run(update.name, func(t *testing.T) {
			overtake := func(t *testing.T, a, b *Manager) {
				t.Helper()
				if err := b.UpdateEtcd(settingsOrderDB, &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}); err != nil {
					t.Errorf("UpdateEtcd on node b: %v", err)
				}
				if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
					t.Errorf("FollowCatalogRecord: %v", err)
				}
			}
			t.Run("read fails", func(t *testing.T) {
				a, b, cat := newSettingsOrderNodes(t)
				cat.afterUpdate = func() {
					overtake(t, a, b)
					cat.getErr = catalogGetFailedError{}
				}
				if err := update.run(a); !errors.Is(err, catalogGetFailedError{}) {
					t.Fatalf("update = %v, want the second read's failure", err)
				}
			})
			t.Run("record gone", func(t *testing.T) {
				a, b, cat := newSettingsOrderNodes(t)
				db, _ := a.Local(settingsOrderDB, settingsOrderTenant)
				cat.afterUpdate = func() {
					overtake(t, a, b)
					if err := cat.Delete(context.Background(), settingsOrderTenant, settingsOrderDB, db.Incarnation(), ""); err != nil {
						t.Errorf("Delete: %v", err)
					}
				}
				var notFound *NotFoundError
				if err := update.run(a); !errors.As(err, &notFound) {
					t.Fatalf("update = %v, want *NotFoundError", err)
				}
			})
		})
	}
}

// TestSettingsUpdate_ObserverResolvesTheDatabase: the observer resolves the
// database again on the goroutine that notified it, as the server's does, and
// that lookup reconciles the entry and notifies in turn. Neither the update
// nor the follow deadlocks.
func TestSettingsUpdate_ObserverResolvesTheDatabase(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	addrs := []string{"127.0.0.1:2381", "127.0.0.1:2382"}
	// Each notification, while there are addresses left, first moves the
	// listener through node b, so the lookup inside it adopts a new setting
	// and notifies again, nested.
	left := []string{}
	depth, deepest := 0, 0
	a.SetEtcdObserver(func(tenantID, name string, _ *EtcdConfig) error {
		depth++
		defer func() { depth-- }()
		deepest = max(deepest, depth)
		if len(left) > 0 {
			next := left[0]
			left = left[1:]
			if err := b.UpdateEtcd(name, &EtcdConfig{Enabled: true, ListenAddr: next}); err != nil {
				return err
			}
		}
		_, err := a.GetOwned(name, tenantID)
		return err
	})
	paths := map[string]func() error{
		"update": func() error {
			return a.UpdateEtcd(settingsOrderDB, &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"})
		},
		"follow": func() error {
			if err := b.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
				return err
			}
			return a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB)
		},
	}
	for name, run := range paths {
		t.Run(name, func(t *testing.T) {
			left, deepest = addrs, 0
			done := make(chan error, 1)
			go func() { done <- run() }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("%s did not return: a nested notification deadlocked", name)
			}
			if deepest != 1+len(addrs) {
				t.Fatalf("notifications nested %d deep, want %d", deepest, 1+len(addrs))
			}
			assertSettings(t, a, ProtocolConfig{Etcd: &EtcdConfig{Enabled: true, ListenAddr: addrs[1]}}, nil)
		})
	}
}

// TestSettingsUpdate_ConcurrentWritersAndReadersConverge: updates of every
// kind through two nodes run beside every reader. Once the last returns and
// the record is followed, the node applies what the record holds; and with
// only its own updates, it does so without that follow.
func TestSettingsUpdate_ConcurrentWritersAndReadersConverge(t *testing.T) {
	const rounds = 50
	for _, remote := range []bool{false, true} {
		name := "local writers"
		if remote {
			name = "writers on two nodes"
		}
		t.Run(name, func(t *testing.T) {
			a, b, _ := newSettingsOrderNodes(t)
			writers := []*Manager{a}
			if remote {
				writers = append(writers, b)
			}
			var wg sync.WaitGroup
			start := func(run func(i int) error) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range rounds {
						if err := run(i); err != nil {
							t.Errorf("round %d: %v", i, err)
							return
						}
					}
				}()
			}
			for _, m := range writers {
				start(func(i int) error {
					return m.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: i%2 == 0, PostgreSQL: i%3 == 0})
				})
				start(func(i int) error {
					if i%2 == 0 {
						return m.UpdateEtcd(settingsOrderDB, &EtcdConfig{})
					}
					return m.UpdateEtcd(settingsOrderDB, settingsOrderEtcd())
				})
				start(func(i int) error {
					if i%2 == 0 {
						return m.UpdateSQL(settingsOrderDB, nil)
					}
					return m.UpdateSQL(settingsOrderDB, &SQLConfig{Concurrency: ConcurrencyPessimistic})
				})
			}
			for _, reader := range settingsReaders() {
				start(func(int) error { return reader.run(a) })
			}
			wg.Wait()
			if remote {
				if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
					t.Fatalf("FollowCatalogRecord: %v", err)
				}
			}
			record := catalogRecord(t, a, settingsOrderTenant, settingsOrderDB)
			assertSettings(t, a, record.Protocol, record.SQL)
		})
	}
}
