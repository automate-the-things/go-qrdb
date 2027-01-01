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
	"log/slog"
	"time"
)

// etcdTurnTimeout bounds an etcd update's wait for the EtcdObserver to be told
// of it. It covers a call already running and the one after it.
const etcdTurnTimeout = 2 * time.Minute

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
// The calls for one database never overlap, and each carries the setting the
// database holds on this node when the call starts. A setting that changes
// during a call is told in another call after it, so the last call always
// carries the setting the database holds. fn may resolve the database, which
// can adopt a setting: that one is told once fn has returned. fn must not
// update the etcd setting of the database it is called for through the same
// manager, which would wait for the call it is made from.
type EtcdObserver func(tenantID, name string, cfg *EtcdConfig) error

// etcdObserverRef boxes an EtcdObserver for an atomic.Pointer.
type etcdObserverRef struct{ fn EtcdObserver }

// SetEtcdObserver registers fn as the manager's EtcdObserver, replacing any
// earlier one; nil unregisters it. fn is called at once for every database
// open on this node whose applied setting enables etcd: the databases opened
// at boot, before anything could observe them.
func (m *Manager) SetEtcdObserver(fn EtcdObserver) {
	if fn == nil {
		m.etcdObserver.Store(nil)
		return
	}
	m.etcdObserver.Store(&etcdObserverRef{fn: fn})
	m.databases.Range(func(_, value any) bool {
		db, ok := value.(*Database)
		if !ok {
			return true
		}
		if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled && !db.Dropping() {
			m.observeEtcd(db.TenantID(), db.Name())
		}
		return true
	})
}

// etcdTurn is one call of the EtcdObserver for one database. err is what the
// observer returned, set before done is closed.
type etcdTurn struct {
	done chan struct{}
	err  error
}

// takeEtcdTurn has the EtcdObserver told the etcd setting tenantID's database
// name holds, in a turn that starts after this call, and returns that turn.
//
// When no turn of the database is running, this goroutine runs it, and every
// turn asked for meanwhile, before it returns. When one is running, its
// goroutine runs the next one too, and this call returns at once without
// waiting: the caller may be inside the observer itself, or hold the claim
// the observer waits for.
//
// Whoever changes the setting takes a turn after the change, so a turn that
// read the setting before it is always followed by one that reads it after.
func (m *Manager) takeEtcdTurn(tenantID, name string) *etcdTurn {
	key := keyFor(tenantID, name)
	m.etcdTurnsMu.Lock()
	first, running := m.etcdTurns[key]
	if first == nil {
		first = &etcdTurn{done: make(chan struct{})}
	}
	if running {
		m.etcdTurns[key] = first
		m.etcdTurnsMu.Unlock()
		return first
	}
	if m.etcdTurns == nil {
		m.etcdTurns = make(map[dbKey]*etcdTurn)
	}
	m.etcdTurns[key] = nil
	m.etcdTurnsMu.Unlock()

	for turn := first; turn != nil; turn = m.nextEtcdTurn(key) {
		turn.err = m.notifyEtcd(tenantID, name, m.heldEtcd(key))
		if turn.err != nil {
			m.logger.Warn("etcd listener did not follow the database's etcd setting",
				slog.String("tenant", tenantID),
				slog.String("name", name),
				slog.String("error", turn.err.Error()))
		}
		close(turn.done)
	}
	return first
}

// nextEtcdTurn returns the turn asked for while key's last one ran, or ends
// the run and returns nil when there is none.
func (m *Manager) nextEtcdTurn(key dbKey) *etcdTurn {
	m.etcdTurnsMu.Lock()
	defer m.etcdTurnsMu.Unlock()
	next := m.etcdTurns[key]
	if next == nil {
		delete(m.etcdTurns, key)
		return nil
	}
	m.etcdTurns[key] = nil
	return next
}

// heldEtcd returns the etcd setting key's database holds on this node, nil
// when the database is not open here.
func (m *Manager) heldEtcd(key dbKey) *EtcdConfig {
	db, ok := m.Local(key.name, key.tenant)
	if !ok {
		return nil
	}
	return db.ProtocolConfig().Etcd
}

// applyEtcd has the EtcdObserver told of an etcd update recorded for db. The
// update stands in the catalog whatever comes of it here, so every failure is a
// *SettingsNotAppliedError: one that wraps what the observer returned, or
// ctx's error when the turn has not ended when ctx does -- it still comes.
func (m *Manager) applyEtcd(ctx context.Context, db *Database) error {
	turn := m.takeEtcdTurn(db.TenantID(), db.Name())
	select {
	case <-turn.done:
	default:
		select {
		case <-turn.done:
		case <-ctx.Done():
			return notApplied(db, ctx.Err())
		}
	}
	if turn.err != nil {
		return notApplied(db, turn.err)
	}
	return nil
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
// observer's failure to (create, open, adopt, drop): the setting is applied
// all the same, and the turn logs the failure.
func (m *Manager) observeEtcd(tenantID, name string) {
	m.takeEtcdTurn(tenantID, name)
}

// observeEtcdEnabled is observeEtcd for a database that has just come to
// this node (created or opened): a database without etcd enabled has no
// listener to stop, so the observer is told only of an enabled one.
func (m *Manager) observeEtcdEnabled(db *Database) {
	if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled {
		m.observeEtcd(db.TenantID(), db.Name())
	}
}

// sameEtcd reports whether a and b are the same etcd setting.
func sameEtcd(a, b *EtcdConfig) bool {
	return sameProtocol(ProtocolConfig{Etcd: a}, ProtocolConfig{Etcd: b})
}
