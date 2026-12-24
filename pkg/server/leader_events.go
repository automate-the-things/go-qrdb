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

package server

import (
	"sync/atomic"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
)

// LeaderEvents relays a quicraft host's leader-readiness events to the
// tenant Raft factory. A host's event listener is fixed when the host is
// built, before BuildTenantInfra builds the factory that consumes the events,
// so the host builder installs Listener and BuildTenantInfra binds the
// factory (TenantInfraConfig.LeaderEvents). An event delivered before the
// bind is dropped: nothing that consumes it exists yet.
type LeaderEvents struct {
	ready atomic.Pointer[func(quicraftconfig.LeaderInfo)]
}

// NewLeaderEvents returns a relay with nothing bound.
func NewLeaderEvents() *LeaderEvents {
	return &LeaderEvents{}
}

// Listener returns the host event listener that feeds the relay. It sets only
// OnLeaderReady, which quicraft delivers on its event dispatcher goroutine.
func (e *LeaderEvents) Listener() *quicraftconfig.EventListener {
	return &quicraftconfig.EventListener{OnLeaderReady: e.leaderReady}
}

// Bind directs every later leader-readiness event to fn, replacing any
// earlier binding.
func (e *LeaderEvents) Bind(fn func(quicraftconfig.LeaderInfo)) {
	e.ready.Store(&fn)
}

func (e *LeaderEvents) leaderReady(info quicraftconfig.LeaderInfo) {
	if fn := e.ready.Load(); fn != nil {
		(*fn)(info)
	}
}
