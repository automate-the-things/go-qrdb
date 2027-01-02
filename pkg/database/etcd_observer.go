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
	"log/slog"
	"time"
)

// etcdTurnTimeout bounds every wait for the EtcdObserver to be told of a
// change, beside the waiting caller's own context. It covers a call already
// running and the one after it.
const etcdTurnTimeout = 2 * time.Minute

// errEtcdTurnsClosed ends a turn the closed manager no longer runs.
var errEtcdTurnsClosed = errors.New("database: manager closed: the etcd listener is no longer told of changes")

// EtcdObserver is told the etcd setting a database applies on this node,
// each time that setting takes effect here: when the database is created or
// opened on this node, when its setting is updated through any transport,
// when this node adopts a setting another node wrote to the catalog, and --
// with a nil setting -- when the database leaves this node (dropped, or
// released because its record is gone). The server orchestrator registers
// one to start, move and stop the database's etcd listener (go-qrdb#2015),
// so the listener follows the applied setting on every path rather than on
// the one transport that used to call it.
//
// The calls for one database are turns. They never overlap, and each carries
// the setting the database holds on this node when the turn starts:
//
//   - A goroutine of the manager's own runs them, one for each database that
//     has turns to run, and ends with the last of them. A turn asked for
//     while another runs comes after it; every change made before it starts
//     shares it. So the last turn always carries the setting the database
//     holds.
//   - Whoever changes the setting asks for a turn after the change and then
//     waits for it, never longer than its context and etcdTurnTimeout. A wait
//     that ends first leaves the turn to run.
//   - An update and a drop wait for their turn wherever it is in line. A drop
//     gives up its claims on the name first, so a turn that resolves the
//     database is not held up by the drop that waits for it. Every other path
//     (create, open, adopt, release) waits only for a turn that starts at
//     once, and not at all while one runs: it may be reached from inside that
//     one.
//   - Close runs no further turn and returns once the running ones have
//     ended.
//
// fn may therefore resolve the database, which can adopt a setting: that one
// is told once fn has returned. fn must not update the etcd setting of the
// database it is called for, drop that database or close the manager: each
// waits for the call it is made from.
type EtcdObserver func(tenantID, name string, cfg *EtcdConfig) error

// etcdObserverRef boxes an EtcdObserver for an atomic.Pointer.
type etcdObserverRef struct{ fn EtcdObserver }

// SetEtcdObserver registers fn as the manager's EtcdObserver, replacing any
// earlier one; nil unregisters it. fn is called at once for every database
// open on this node whose applied setting enables etcd: the databases opened
// at boot, before anything could observe them. It waits for those calls for
// etcdTurnTimeout in all; the rest go on without it.
func (m *Manager) SetEtcdObserver(fn EtcdObserver) {
	if fn == nil {
		m.etcdObserver.Store(nil)
		return
	}
	m.etcdObserver.Store(&etcdObserverRef{fn: fn})
	ctx, cancel := context.WithTimeout(context.Background(), etcdTurnTimeout)
	defer cancel()
	m.databases.Range(func(_, value any) bool {
		db, ok := value.(*Database)
		if !ok {
			return true
		}
		if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled && !db.Dropping() {
			m.observeEtcd(ctx, db.TenantID(), db.Name())
		}
		return true
	})
}

// etcdTurn is one call of the EtcdObserver for one database. db and err are
// set before done is closed: db is the database the turn told the observer of,
// nil when the name had none on this node or another one by the time the
// observer returned, and err is what the observer returned.
type etcdTurn struct {
	done chan struct{}
	db   *Database
	err  error
}

// wait waits for the turn to end and reports whether it did before ctx.
func (t *etcdTurn) wait(ctx context.Context) bool {
	select {
	case <-t.done:
		return true
	default:
	}
	select {
	case <-t.done:
		return true
	case <-ctx.Done():
		return false
	}
}

// takeEtcdTurn has the EtcdObserver told the etcd setting tenantID's database
// name holds, in a turn that starts after this call, and returns that turn
// without waiting for it. starts reports that no turn of the database was
// running, so this one starts at once; only then may a caller that can be
// inside the observer wait for it. Once Close has begun the turn returned has
// already ended with errEtcdTurnsClosed.
//
// Whoever changes the setting takes a turn after the change, so a turn that
// read the setting before it is always followed by one that reads it after.
func (m *Manager) takeEtcdTurn(tenantID, name string) (turn *etcdTurn, starts bool) {
	key := keyFor(tenantID, name)
	m.etcdTurnsMu.Lock()
	defer m.etcdTurnsMu.Unlock()
	if m.etcdTurnsClosed {
		// A turn still queued is ended by the running one (endEtcdTurn), so
		// this caller gets a turn of its own that has already failed.
		ended := &etcdTurn{done: make(chan struct{}), err: errEtcdTurnsClosed}
		close(ended.done)
		return ended, false
	}
	turn, running := m.etcdTurns[key]
	if turn == nil {
		turn = &etcdTurn{done: make(chan struct{})}
	}
	if running {
		m.etcdTurns[key] = turn
		return turn, false
	}
	if m.etcdTurns == nil {
		m.etcdTurns = make(map[dbKey]*etcdTurn)
	}
	m.etcdTurns[key] = nil
	m.etcdRunners.Add(1)
	go m.runEtcdTurns(key, tenantID, name, turn)
	return turn, true
}

// runEtcdTurns runs turn, and every turn of key asked for meanwhile.
func (m *Manager) runEtcdTurns(key dbKey, tenantID, name string, turn *etcdTurn) {
	defer m.etcdRunners.Done()
	for turn != nil {
		db, cfg := m.heldEtcd(key)
		err := m.notifyEtcd(tenantID, name, cfg)
		// The observer can resolve the database, which can release it and
		// open its successor.
		if now, _ := m.heldEtcd(key); sameDatabase(db, now) {
			turn.db = db
		}
		if err != nil {
			m.logger.Warn("etcd listener did not follow the database's etcd setting",
				slog.String("tenant", tenantID),
				slog.String("name", name),
				slog.String("error", err.Error()))
		}
		turn = m.endEtcdTurn(key, turn, err)
	}
}

// endEtcdTurn ends turn with err and returns the turn asked for while it ran.
// When there is none, or the manager is closed, it ends key's run and returns
// nil. The run has ended by the time a waiter of turn sees it done, so that
// waiter's next turn starts at once.
func (m *Manager) endEtcdTurn(key dbKey, turn *etcdTurn, err error) *etcdTurn {
	m.etcdTurnsMu.Lock()
	defer m.etcdTurnsMu.Unlock()
	turn.err = err
	defer close(turn.done)
	next := m.etcdTurns[key]
	if next != nil && m.etcdTurnsClosed {
		next.err = errEtcdTurnsClosed
		close(next.done)
		next = nil
	}
	if next == nil {
		delete(m.etcdTurns, key)
		return nil
	}
	m.etcdTurns[key] = nil
	return next
}

// closeEtcdTurns has no further turn run and waits for the running ones to
// end, so none outlives the manager.
func (m *Manager) closeEtcdTurns() {
	m.etcdTurnsMu.Lock()
	m.etcdTurnsClosed = true
	m.etcdTurnsMu.Unlock()
	m.etcdRunners.Wait()
}

// heldEtcd returns key's database as it is open on this node and the etcd
// setting it holds, both nil when it is not open here.
func (m *Manager) heldEtcd(key dbKey) (*Database, *EtcdConfig) {
	db, ok := m.Local(key.name, key.tenant)
	if !ok {
		return nil, nil
	}
	return db, db.ProtocolConfig().Etcd
}

// sameDatabase reports whether a and b are one database: the same open entry,
// or two entries of the same incarnation, as when it was opened again.
func sameDatabase(a, b *Database) bool {
	if a == nil || b == nil {
		return false
	}
	return a == b || a.Incarnation() != "" && a.Incarnation() == b.Incarnation()
}

// applyEtcd has the EtcdObserver told of an etcd update recorded for db. The
// update stands in the catalog whatever comes of it here, so every failure is a
// *SettingsNotAppliedError. It wraps ctx's error when the turn has not ended
// when ctx does -- it still comes -- a *NotFoundError when the turn found db
// gone from this node, or another database under its name, or when the catalog
// has no record of db's incarnation by then, and otherwise what the observer
// returned. What it returned for another database is not db's. The catalog is
// read because this node may not have followed another node's drop yet, and a
// record that cannot be read is a failure too.
func (m *Manager) applyEtcd(ctx context.Context, db *Database) error {
	turn, _ := m.takeEtcdTurn(db.TenantID(), db.Name())
	if !turn.wait(ctx) {
		return notApplied(db, ctx.Err())
	}
	switch {
	case errors.Is(turn.err, errEtcdTurnsClosed):
		return notApplied(db, turn.err)
	case !sameDatabase(turn.db, db):
		return notApplied(db, &NotFoundError{Name: db.Name()})
	}
	current, err := m.recorded(ctx, db)
	switch {
	case err == nil && !current:
		return notApplied(db, &NotFoundError{Name: db.Name()})
	case turn.err != nil:
		return notApplied(db, turn.err)
	case err != nil:
		return notApplied(db, err)
	}
	return nil
}

// recorded reports whether the catalog holds a record of db's incarnation. The
// read ends with ctx, and after catalogTimeout at the latest.
func (m *Manager) recorded(ctx context.Context, db *Database) (bool, error) {
	cat, err := m.catalog("update database")
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, catalogTimeout)
	defer cancel()
	_, current, err := readCurrent(ctx, cat, keyFor(db.TenantID(), db.Name()), db)
	return current, err
}

// notifyEtcd calls the registered EtcdObserver, if any, with cfg and returns
// what it returned. Only a turn calls it (takeEtcdTurn), so the calls for one
// database stay in order.
func (m *Manager) notifyEtcd(tenantID, name string, cfg *EtcdConfig) error {
	ref := m.etcdObserver.Load()
	if ref == nil {
		return nil
	}
	return ref.fn(tenantID, name, cfg)
}

// observeEtcd takes a turn on a path that has no caller to report the
// observer's failure to (create, open, adopt, release): the setting is applied
// all the same, and the turn logs the failure. It waits only for a turn that
// starts at once, because such a path can be reached from inside the observer.
func (m *Manager) observeEtcd(ctx context.Context, tenantID, name string) {
	if turn, starts := m.takeEtcdTurn(tenantID, name); starts {
		m.awaitEtcdTurn(ctx, tenantID, name, turn)
	}
}

// awaitEtcdTurn waits for turn to end, for as long as ctx and etcdTurnTimeout
// allow. A turn that takes longer is logged and goes on.
func (m *Manager) awaitEtcdTurn(ctx context.Context, tenantID, name string, turn *etcdTurn) {
	ctx, cancel := context.WithTimeout(ctx, etcdTurnTimeout)
	defer cancel()
	if !turn.wait(ctx) {
		m.logger.Warn("etcd listener has not followed the database's etcd setting yet",
			slog.String("tenant", tenantID),
			slog.String("name", name),
			slog.String("error", ctx.Err().Error()))
	}
}

// observeEtcdEnabled is observeEtcd for a database that has just come to
// this node (created or opened): a database without etcd enabled has no
// listener to stop, so the observer is told only of an enabled one.
func (m *Manager) observeEtcdEnabled(ctx context.Context, db *Database) {
	if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled {
		m.observeEtcd(ctx, db.TenantID(), db.Name())
	}
}

// sameEtcd reports whether a and b are the same etcd setting.
func sameEtcd(a, b *EtcdConfig) bool {
	return sameProtocol(ProtocolConfig{Etcd: a}, ProtocolConfig{Etcd: b})
}
