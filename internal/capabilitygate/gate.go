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
	"context"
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

// ForNode returns the gate of the node admin reports for. It reads the profile
// from that report, so what the node refuses and what it says it serves cannot
// differ. A nil admin, or one that cannot answer, leaves the process-wide
// profile (capabilities.Get).
func ForNode(ctx context.Context, admin service.AdminServicer) Gate {
	if admin != nil {
		if caps, err := admin.Capabilities(ctx); err == nil && caps != nil {
			return FromProfile(*caps)
		}
	}
	return FromProfile(capabilities.Get())
}

// FromProfile returns the gate of profile. Only a service a config key turned
// off is refused: one the state machine does not serve is answered by the
// engine, as it is without a gate.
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
