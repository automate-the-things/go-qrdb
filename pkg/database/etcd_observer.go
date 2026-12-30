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

import "log/slog"

// EtcdObserver is told the etcd setting a database applies on this node,
// each time that setting takes effect here: when the database is created or
// opened on this node, when its setting is updated through any transport,
// when this node adopts a setting another node wrote to the catalog, and --
// with a nil setting -- when the database leaves this node (dropped, or
// released because its record is gone). The server orchestrator registers
// one to start, move and stop the database's etcd listener (go-qrdb#2015),
// so the listener follows the applied setting on every path rather than on
// the one transport that used to call it.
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
			m.observeEtcd(db.TenantID(), db.Name(), cfg)
		}
		return true
	})
}

// notifyEtcd tells the registered EtcdObserver, if any, that tenantID's
// database name now applies cfg on this node, and returns what it returned.
func (m *Manager) notifyEtcd(tenantID, name string, cfg *EtcdConfig) error {
	ref := m.etcdObserver.Load()
	if ref == nil {
		return nil
	}
	return ref.fn(tenantID, name, cfg)
}

// observeEtcd is notifyEtcd on a path that has no caller to report the
// observer's failure to (create, open, adopt, drop): the setting is applied
// all the same, and the failure is logged.
func (m *Manager) observeEtcd(tenantID, name string, cfg *EtcdConfig) {
	if err := m.notifyEtcd(tenantID, name, cfg); err != nil {
		m.logger.Warn("etcd listener did not follow the database's etcd setting",
			slog.String("tenant", tenantID),
			slog.String("name", name),
			slog.String("error", err.Error()))
	}
}

// observeEtcdEnabled is observeEtcd for a database that has just come to
// this node (created or opened): a database without etcd enabled has no
// listener to stop, so the observer is told only of an enabled one.
func (m *Manager) observeEtcdEnabled(db *Database) {
	if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled {
		m.observeEtcd(db.TenantID(), db.Name(), cfg)
	}
}

// sameEtcd reports whether a and b are the same etcd setting.
func sameEtcd(a, b *EtcdConfig) bool {
	return sameProtocol(ProtocolConfig{Etcd: a}, ProtocolConfig{Etcd: b})
}
