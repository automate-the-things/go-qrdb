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

// Package smwatch connects a state machine of the statemachine registry to a
// node's watch hub.
package smwatch

import (
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Into makes a key-value state machine hand every change it applies to hub,
// after the change is in its store. The events carry the key and the value and
// no revision: such a state machine keeps no history. A nil hub gets nothing.
func Into(hub *watch.Hub) statemachine.KVOption {
	if hub == nil {
		return func(*statemachine.KVStateMachine) {}
	}
	return statemachine.WithKVWatchManager(changes{hub})
}

// changes is the statemachine.WatchManager over a hub.
type changes struct{ hub *watch.Hub }

// Notify implements statemachine.WatchManager. The hub's watchers read an
// event after Notify returns, so the value is copied out of the log entry.
func (c changes) Notify(key string, value []byte, _ uint64, deleted bool) {
	k := []byte(key)
	if deleted {
		c.hub.NotifyDelete(k, &kv.KeyValue{Key: k}, nil)
		return
	}
	c.hub.NotifyPut(k, &kv.KeyValue{Key: k, Value: append([]byte(nil), value...)}, nil)
}
