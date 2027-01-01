package database

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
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

// settingsOrderUpdate is one settings update and what the database holds after it.
type settingsOrderUpdate struct {
	name     string
	run      func(*Manager) error
	protocol ProtocolConfig
	sql      *SQLConfig
}

func settingsOrderUpdates() []settingsOrderUpdate {
	return []settingsOrderUpdate{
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
		for _, update := range settingsOrderUpdates() {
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
		for _, update := range settingsOrderUpdates() {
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
	var seen []*EtcdConfig
	a.SetEtcdObserver(func(_, _ string, cfg *EtcdConfig) error { seen = append(seen, cfg); return nil })
	seen = nil
	if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcd on node a: %v", err)
	}
	assertSettings(t, a, ProtocolConfig{Etcd: moved}, nil)
	recorded := catalogRecord(t, a, settingsOrderTenant, settingsOrderDB).Protocol.Etcd
	if len(seen) == 0 || !sameEtcd(seen[len(seen)-1], recorded) {
		t.Fatalf("etcd observer saw %+v, want the recorded %+v last", seen, recorded)
	}
}

// blockingObserver is an EtcdObserver whose first call waits for release
// before it applies its setting, as a listener slow to stop does. applied
// holds the settings in the order the calls ended.
type blockingObserver struct {
	entered chan struct{}
	release chan struct{}
	err     error // what every call after the first returns

	mu      sync.Mutex
	calls   int
	applied []*EtcdConfig
}

func newBlockingObserver() *blockingObserver {
	return &blockingObserver{entered: make(chan struct{}), release: make(chan struct{})}
}

func (o *blockingObserver) observe(_, _ string, cfg *EtcdConfig) error {
	o.mu.Lock()
	o.calls++
	first := o.calls == 1
	o.mu.Unlock()
	var err error
	if first {
		close(o.entered)
		<-o.release
	} else {
		err = o.err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.applied = append(o.applied, cfg)
	return err
}

// startBlockedFollow has node a follow node b's change to cfg on another
// goroutine, up to a's observer o, which holds it. The returned function lets
// it go on and waits for its end and that of every turn asked for since.
func startBlockedFollow(t *testing.T, a, b *Manager, o *blockingObserver, cfg *EtcdConfig) (finish func()) {
	t.Helper()
	// Registered while etcd is disabled, o is not called for the open entry.
	if err := a.UpdateEtcd(settingsOrderDB, &EtcdConfig{}); err != nil {
		t.Fatalf("UpdateEtcd(disabled): %v", err)
	}
	a.SetEtcdObserver(o.observe)
	if err := b.UpdateEtcd(settingsOrderDB, cfg); err != nil {
		t.Fatalf("UpdateEtcd on node b: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB)
	}()
	select {
	case <-o.entered:
	case err := <-done:
		t.Fatalf("the follow ended without calling the observer: %v", err)
	}
	return sync.OnceFunc(func() {
		close(o.release)
		if err := <-done; err != nil {
			t.Errorf("the held follow: %v", err)
		}
		awaitEtcdTurnsEnded(t, a)
	})
}

// TestEtcdObserver_LastCallCarriesTheHeldSetting: a follow is held inside the
// etcd observer while another change of the setting is followed. The later
// setting is applied after the held one, never before it.
func TestEtcdObserver_LastCallCarriesTheHeldSetting(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	first := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	last := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2381"}
	finish := startBlockedFollow(t, a, b, o, first)
	defer finish()

	if err := b.UpdateEtcd(settingsOrderDB, last); err != nil {
		t.Fatalf("UpdateEtcd on node b: %v", err)
	}
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	finish()
	assertSettings(t, a, ProtocolConfig{Etcd: last}, nil)
	if len(o.applied) != 2 || !sameEtcd(o.applied[0], first) || !sameEtcd(o.applied[1], last) {
		t.Fatalf("observer applied %+v, want %+v and then %+v", o.applied, first, last)
	}
}

// TestEtcdObserver_ReleaseDuringACallIsToldLast: a database that leaves the
// node while the observer is still applying its setting is told gone after it.
func TestEtcdObserver_ReleaseDuringACallIsToldLast(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
	defer finish()

	if err := b.DropForTenant(tenantContext(settingsOrderTenant), settingsOrderDB); err != nil {
		t.Fatalf("DropForTenant on node b: %v", err)
	}
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	finish()
	if n := len(o.applied); n != 2 || o.applied[1] != nil {
		t.Fatalf("observer applied %+v, want the setting and then nil", o.applied)
	}
}

// etcdTurnAsked reports whether a turn is waiting behind the running one.
func etcdTurnAsked(m *Manager) bool {
	m.etcdTurnsMu.Lock()
	defer m.etcdTurnsMu.Unlock()
	return m.etcdTurns[keyFor(settingsOrderTenant, settingsOrderDB)] != nil
}

// TestUpdateEtcd_ReturnsTheRefusalOfItsOwnTurn: an etcd update that finds the
// observer busy waits for the call that carries it, and returns its refusal.
func TestUpdateEtcd_ReturnsTheRefusalOfItsOwnTurn(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	o.err = listenerRefusedError{}
	finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
	defer finish()

	moved := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	updated := make(chan error, 1)
	go func() { updated <- a.UpdateEtcd(settingsOrderDB, moved) }()
	for deadline := time.Now().Add(30 * time.Second); !etcdTurnAsked(a); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the update asked for no turn")
		}
	}
	select {
	case err := <-updated:
		t.Fatalf("UpdateEtcd returned %v before its turn", err)
	default:
	}
	finish()
	assertListenerRefused(t, <-updated)
	assertSettings(t, a, ProtocolConfig{Etcd: moved}, nil)
}

// TestUpdateEtcd_ReportsARefusalAsRecorded: an etcd update the observer
// refuses is recorded, and its error says so and carries the refusal.
func TestUpdateEtcd_ReportsARefusalAsRecorded(t *testing.T) {
	a, _, _ := newSettingsOrderNodes(t)
	a.SetEtcdObserver(func(_, _ string, _ *EtcdConfig) error { return listenerRefusedError{} })
	moved := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2380"}
	assertListenerRefused(t, a.UpdateEtcd(settingsOrderDB, moved))
	assertSettings(t, a, ProtocolConfig{Etcd: moved}, nil)
}

// assertListenerRefused requires err to be an update that is recorded and that
// the observer refused.
func assertListenerRefused(t *testing.T, err error) {
	t.Helper()
	var notApplied *SettingsNotAppliedError
	if !errors.As(err, &notApplied) || !errors.Is(err, listenerRefusedError{}) {
		t.Fatalf("UpdateEtcd = %v, want *SettingsNotAppliedError for the observer's refusal", err)
	}
}

// listenerRefusedError is an observer's refusal.
type listenerRefusedError struct{}

func (listenerRefusedError) Error() string { return "listener refused" }

// TestApplyEtcd_ReportsATurnThatDoesNotCome: an update whose wait ends before
// its turn does reports the setting recorded and not applied; the turn still
// comes.
func TestApplyEtcd_ReportsATurnThatDoesNotCome(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	o := newBlockingObserver()
	finish := startBlockedFollow(t, a, b, o, settingsOrderEtcd())
	defer finish()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db, _ := a.Local(settingsOrderDB, settingsOrderTenant)
	err := a.applyEtcd(ctx, db)
	var notApplied *SettingsNotAppliedError
	if !errors.As(err, &notApplied) || !errors.Is(err, context.Canceled) {
		t.Fatalf("applyEtcd = %v, want *SettingsNotAppliedError for the ended wait", err)
	}
	finish()
	if len(o.applied) != 2 {
		t.Fatalf("observer called %d times, want 2", len(o.applied))
	}
}

// TestFollowCatalogRecord_WarnsWhileItIsOvertaken: a follow overtaken by an
// update at every read goes on until the updates stop, and says so in the log.
func TestFollowCatalogRecord_WarnsWhileItIsOvertaken(t *testing.T) {
	a, _, cat := newSettingsOrderNodes(t)
	var log bytes.Buffer
	a.logger = slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelWarn}))
	var overtake func()
	updates := 0
	overtake = func() {
		updates++
		if err := a.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: updates%2 == 1}); err != nil {
			t.Errorf("UpdateProtocol: %v", err)
		}
		if updates <= settleWarnEvery {
			cat.afterGet = overtake
		}
	}
	cat.afterGet = overtake
	if err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB); err != nil {
		t.Fatalf("FollowCatalogRecord: %v", err)
	}
	if n := strings.Count(log.String(), "settings keep changing"); n != 1 {
		t.Fatalf("%d warnings after %d overtaken reads, want 1:\n%s", n, updates, log.String())
	}
	assertSettings(t, a, ProtocolConfig{MySQL: updates%2 == 1, Etcd: settingsOrderEtcd()}, nil)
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
	for _, update := range settingsOrderUpdates() {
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

// rereadCatalog hands every Get the recorded record changed by change, when
// that is set.
type rereadCatalog struct {
	*updateHookCatalog
	change func(*DatabaseMeta)
}

func (c *rereadCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	meta, err := c.updateHookCatalog.Get(ctx, tenantID, name)
	if err == nil && c.change != nil {
		c.change(&meta)
	}
	return meta, err
}

// TestReadCurrent_RefusesARecordOfAnotherDatabase: a record of the entry's
// incarnation that names another tenant or database settles nothing on the
// entry and releases nothing, on a follow and on an update's read-back.
func TestReadCurrent_RefusesARecordOfAnotherDatabase(t *testing.T) {
	changes := map[string]func(*DatabaseMeta){
		"tenant": func(meta *DatabaseMeta) { meta.TenantID = "other" },
		"name":   func(meta *DatabaseMeta) { meta.Name = "other" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			a, b, hooks := newSettingsOrderNodes(t)
			cat := &rereadCatalog{updateHookCatalog: hooks}
			a.SetCatalog(cat)
			var invalid *InvalidCatalogRecordError

			// The follow's first read finds b's setting, its second a record
			// of another database.
			if err := b.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true}); err != nil {
				t.Fatalf("UpdateProtocol on node b: %v", err)
			}
			cat.afterList = func() { cat.change = change }
			if err := a.FollowCatalog(context.Background()); !errors.As(err, &invalid) {
				t.Fatalf("FollowCatalog = %v, want *InvalidCatalogRecordError", err)
			}
			db, ok := a.Local(settingsOrderDB, settingsOrderTenant)
			if !ok {
				t.Fatal("the entry was released for a record of another database")
			}
			want := ProtocolConfig{Etcd: settingsOrderEtcd()}
			if got := db.ProtocolConfig(); !sameProtocol(got, want) {
				t.Fatalf("node applies %+v, want %+v as before", got, want)
			}
			if err := a.release(context.Background(), cat, keyFor(settingsOrderTenant, settingsOrderDB), db); !errors.As(err, &invalid) {
				t.Fatalf("release = %v, want *InvalidCatalogRecordError", err)
			}

			cat.change = nil
			cat.afterUpdate = func() { cat.change = change }
			var notApplied *SettingsNotAppliedError
			err := a.UpdateProtocol(settingsOrderDB, ProtocolConfig{PostgreSQL: true})
			if !errors.As(err, &notApplied) || !errors.As(err, &invalid) {
				t.Fatalf("UpdateProtocol = %v, want *SettingsNotAppliedError for *InvalidCatalogRecordError", err)
			}
		})
	}
}

// TestSettingsUpdate_ReadBackFindsTheRecordGone: an update whose record is
// gone, or replaced, when it is read back returns not found, and the entry
// does not take its settings.
func TestSettingsUpdate_ReadBackFindsTheRecordGone(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		t.Run(map[bool]string{false: "gone", true: "replaced"}[replaced], func(t *testing.T) {
			a, _, hooks := newSettingsOrderNodes(t)
			cat := &rereadCatalog{updateHookCatalog: hooks}
			a.SetCatalog(cat)
			db, _ := a.Local(settingsOrderDB, settingsOrderTenant)
			cat.afterUpdate = func() {
				if replaced {
					cat.change = func(meta *DatabaseMeta) { meta.Incarnation = "successor" }
					return
				}
				if err := cat.Delete(context.Background(), settingsOrderTenant, settingsOrderDB, db.Incarnation(), ""); err != nil {
					t.Errorf("Delete: %v", err)
				}
			}
			var notApplied *SettingsNotAppliedError
			var notFound *NotFoundError
			err := a.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true})
			if !errors.As(err, &notApplied) || !errors.As(err, &notFound) {
				t.Fatalf("UpdateProtocol = %v, want *SettingsNotAppliedError for *NotFoundError", err)
			}
			if db.ProtocolConfig().MySQL {
				t.Fatal("the entry took the settings of a record that is not its own")
			}
		})
	}
}

// TestFollowCatalogRecord_FailedSecondReadKeepsTheDropFence: a record found
// dropping fences the entry even when the second read, for its settings,
// fails: the one made because the settings differ, and the one made because
// another settlement overtook the record.
func TestFollowCatalogRecord_FailedSecondReadKeepsTheDropFence(t *testing.T) {
	for _, overtaken := range []bool{false, true} {
		t.Run(map[bool]string{false: "settings differ", true: "overtaken"}[overtaken], func(t *testing.T) {
			a, b, hooks := newSettingsOrderNodes(t)
			cat := &rereadCatalog{updateHookCatalog: hooks}
			a.SetCatalog(cat)
			if !overtaken {
				if err := b.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true}); err != nil {
					t.Fatalf("UpdateProtocol on node b: %v", err)
				}
			}
			db, _ := a.Local(settingsOrderDB, settingsOrderTenant)
			reads := 0
			cat.change = func(meta *DatabaseMeta) {
				meta.Dropping = true
				reads++
				if overtaken {
					// During each read, another reader settles the entry with
					// settings the record read does not hold.
					db.settleSettings(&a.settingsClock, a.settingsClock.Load(),
						ProtocolConfig{MySQL: reads == 1, PostgreSQL: true, Etcd: settingsOrderEtcd()}, nil)
				}
				if !overtaken || reads == 2 {
					cat.getErr = catalogGetFailedError{}
				}
			}
			err := a.FollowCatalogRecord(context.Background(), settingsOrderTenant, settingsOrderDB)
			if !errors.Is(err, catalogGetFailedError{}) {
				t.Fatalf("FollowCatalogRecord = %v, want the second read's failure", err)
			}
			if !db.Dropping() {
				t.Fatal("the entry of a record read as dropping is not fenced")
			}
		})
	}
}

// TestListForTenant_LeavesOutAnEntryItCouldNotReconcile: an entry whose
// settings differ from the listed record, and whose record cannot be read
// again, is not listed with the settings it holds. The tenant's other
// databases are listed, and the pass reports the failure for its retry.
func TestListForTenant_LeavesOutAnEntryItCouldNotReconcile(t *testing.T) {
	a, b, cat := newSettingsOrderNodes(t)
	ctx := tenantContext(settingsOrderTenant)
	if _, err := a.CreateForTenant(ctx, validMemoryConfig("other")); err != nil {
		t.Fatalf("CreateForTenant(other): %v", err)
	}
	if err := b.UpdateProtocol(settingsOrderDB, ProtocolConfig{MySQL: true}); err != nil {
		t.Fatalf("UpdateProtocol on node b: %v", err)
	}
	names := func() (got []string) {
		t.Helper()
		infos, err := a.ListForTenant(ctx)
		if err != nil {
			t.Fatalf("ListForTenant: %v", err)
		}
		for _, info := range infos {
			got = append(got, info.Name)
		}
		return got
	}

	cat.getErr = catalogGetFailedError{}
	if got := names(); len(got) != 1 || got[0] != "other" {
		t.Fatalf("listed %v, want only the database that was brought in line", got)
	}
	if err := a.FollowCatalog(context.Background()); !errors.Is(err, catalogGetFailedError{}) {
		t.Fatalf("FollowCatalog = %v, want the second read's failure", err)
	}
	cat.getErr = nil
	if got := names(); len(got) != 2 {
		t.Fatalf("listed %v once the record can be read, want both databases", got)
	}
	assertSettings(t, a, ProtocolConfig{MySQL: true, Etcd: settingsOrderEtcd()}, nil)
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
	for _, update := range settingsOrderUpdates() {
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
				err := update.run(a)
				var notApplied *SettingsNotAppliedError
				if !errors.As(err, &notApplied) || !errors.Is(err, catalogGetFailedError{}) {
					t.Fatalf("update = %v, want *SettingsNotAppliedError for the second read's failure", err)
				}
				if !strings.Contains(err.Error(), "recorded but not applied") {
					t.Fatalf("update = %q, want it to say the settings are recorded but not applied", err)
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
				var notApplied *SettingsNotAppliedError
				var notFound *NotFoundError
				if err := update.run(a); !errors.As(err, &notApplied) || !errors.As(err, &notFound) {
					t.Fatalf("update = %v, want *SettingsNotAppliedError for *NotFoundError", err)
				}
			})
		})
	}
}

// TestSettingsUpdate_ObserverResolvesTheDatabase: the observer resolves the
// database again from inside its own call, as the server's does, and
// that lookup adopts a setting and has it told in turn. Neither the update nor
// the follow deadlocks, and the calls follow each other, never nested.
func TestSettingsUpdate_ObserverResolvesTheDatabase(t *testing.T) {
	a, b, _ := newSettingsOrderNodes(t)
	addrs := []string{"127.0.0.1:2381", "127.0.0.1:2382"}
	// Each notification, while there are addresses left, first moves the
	// listener through node b, so the lookup inside it adopts a new setting
	// and asks for another notification.
	left := []string{}
	depth, deepest := 0, 0
	var seen []*EtcdConfig
	a.SetEtcdObserver(func(tenantID, name string, cfg *EtcdConfig) error {
		seen = append(seen, cfg)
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
			left, deepest, seen = addrs, 0, nil
			done := make(chan error, 1)
			go func() { done <- run() }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("%s did not return: a notification inside the observer deadlocked", name)
			}
			awaitEtcdTurnsEnded(t, a)
			if deepest != 1 || len(seen) != 1+len(addrs) {
				t.Fatalf("%d notifications, %d deep; want %d, one at a time", len(seen), deepest, 1+len(addrs))
			}
			want := &EtcdConfig{Enabled: true, ListenAddr: addrs[1]}
			assertSettings(t, a, ProtocolConfig{Etcd: want}, nil)
			if last := seen[len(seen)-1]; !sameEtcd(last, want) {
				t.Fatalf("last notification carried %+v, want %+v", last, want)
			}
		})
	}
}

// TestSettingsUpdate_ConcurrentWritersAndReadersConverge: updates of every
// kind through two nodes run beside every reader. Once the last returns and
// the record is followed, the node applies what the record holds; and with
// only its own updates, it does so without that follow. The etcd observer,
// which resolves the database as the server's does, is never called twice at
// once, and was last told the setting the node applies.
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
			var (
				mu      sync.Mutex
				running int
				last    *EtcdConfig
			)
			a.SetEtcdObserver(func(tenantID, name string, cfg *EtcdConfig) error {
				mu.Lock()
				running++
				if running > 1 {
					t.Errorf("%d etcd observer calls at once", running)
				}
				mu.Unlock()
				_, err := a.GetOwned(name, tenantID)
				mu.Lock()
				defer mu.Unlock()
				running--
				last = cfg
				return err
			})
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
			awaitEtcdTurnsEnded(t, a)
			if !sameEtcd(last, record.Protocol.Etcd) {
				t.Fatalf("etcd observer was last told %+v, want the applied %+v", last, record.Protocol.Etcd)
			}
		})
	}
}
