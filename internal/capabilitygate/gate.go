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

// Package capabilitygate refuses the services an operator turned off with
// mvcc.enabled, watch.enabled or lease.enabled (docs/run-modes/engineering.md,
// Capability gates).
//
// The gate stands where a composition root hands a service to its callers:
// the server's listeners and per-(tenant, database) registry, and an embedded
// node's own client. The engines are built either way, and the node's own uses
// of them take the services the gate has not wrapped.
package capabilitygate

import (
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The config keys a gate reads from the profile and names in its refusals.
const (
	mvccKey  = "mvcc.enabled"
	watchKey = "watch.enabled"
	leaseKey = "lease.enabled"
)

// Gate holds the refusal of each service the node's profile turns off; a nil
// refusal means the service is served. The zero Gate refuses nothing.
type Gate struct {
	mvcc, watch, lease, lock error
}

// FromProfile returns the gate of profile, the effective profile of the node's
// own configuration (config.Config.EffectiveCapabilities). Never pass the
// profile of an admin service's report or the process-wide one: a caller can
// replace the first, another node in the process seals the second, and either
// would turn a service back on. Only a service a config key turned off is
// refused: one the state machine does not serve is answered by the engine, as
// it is without a gate.
func FromProfile(profile capabilities.Capabilities) Gate {
	return Gate{
		mvcc:  refusal(profile, "mvcc", mvccKey),
		watch: refusal(profile, "watch", watchKey),
		lease: refusal(profile, "lease", leaseKey),
		// A lock is a leased key waited on through a watch.
		lock: refusal(profile, "lock", leaseKey, watchKey),
	}
}

// refusal returns the error a caller of svc gets when any of keys turned it
// off, naming each one that did, or nil when none did.
func refusal(profile capabilities.Capabilities, svc string, keys ...string) error {
	var off []string
	for _, key := range keys {
		if capabilities.TurnedOff(profile, key) {
			off = append(off, key+": false")
		}
	}
	if len(off) == 0 {
		return nil
	}
	return &service.CapabilityUnsupportedError{
		Message: svc + ": service turned off by " + strings.Join(off, " and "),
	}
}

// MVCCRefusal returns the refusal of the MVCC service, or nil when it is served.
func (g Gate) MVCCRefusal() error { return g.mvcc }

// WatchRefusal returns the refusal of the watch service, or nil when it is served.
func (g Gate) WatchRefusal() error { return g.watch }

// LeaseRefusal returns the refusal of the lease service, or nil when it is served.
func (g Gate) LeaseRefusal() error { return g.lease }

// LockRefusal returns the refusal of the lock service, or nil when it is served.
func (g Gate) LockRefusal() error { return g.lock }

// MVCC returns svc, or a service refusing every call when MVCC is off. A nil
// svc stays nil, as it does in every method below.
func (g Gate) MVCC(svc service.MVCCKVServicer) service.MVCCKVServicer {
	if svc == nil || g.mvcc == nil {
		return svc
	}
	return &refusedMVCC{refusedKV: refusedKV{err: g.mvcc}}
}

// Watch returns svc, or a service refusing every call when watch is off.
func (g Gate) Watch(svc service.WatchServicer) service.WatchServicer {
	if svc == nil || g.watch == nil {
		return svc
	}
	return &refusedWatch{err: g.watch}
}

// Lease returns svc, or a service refusing every call when lease is off.
func (g Gate) Lease(svc service.LeaseServicer) service.LeaseServicer {
	if svc == nil || g.lease == nil {
		return svc
	}
	return &refusedLease{err: g.lease}
}

// Lock returns svc, or a service refusing every call when lock is off.
func (g Gate) Lock(svc service.LockServicer) service.LockServicer {
	if svc == nil || g.lock == nil {
		return svc
	}
	return &refusedLock{err: g.lock, inner: svc}
}

// NodeLock returns the lock service behind a gated one, for a lock the node
// takes itself while it serves a request: a revision restore of a SQLite
// database holds that database's writer lock. Any other svc is returned as is.
func NodeLock(svc service.LockServicer) service.LockServicer {
	if r, ok := svc.(*refusedLock); ok {
		return r.inner
	}
	return svc
}

// NodeUse marks a call as the node's own. Only packages of this module can
// name it, so an embedder that holds a registry cannot ask for the ungated one.
type NodeUse struct{ _ nodeUse }

type nodeUse struct{}

// nodeUsable is a registry that keeps its gate apart from what it resolves.
type nodeUsable interface {
	NodeRegistry(NodeUse) service.Registry
}

// NodeRegistry returns reg without its gate, for an engine the node runs while
// it serves a request: the SQL engine reads rows through MVCC and waits on row
// locks. Every other check of reg stays. Never hand the result to a caller that
// names one of the gated services. A reg that carries no gate is returned as is.
func NodeRegistry(reg service.Registry) service.Registry {
	if r, ok := reg.(nodeUsable); ok {
		return r.NodeRegistry(NodeUse{})
	}
	return reg
}
