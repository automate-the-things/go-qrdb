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

// Package sqldatacheck carries a node's check for SQL data to the databases
// that keep their keys in a store of their own, inside the module only: such a
// store has no service host to ask, and no exported signature names the check.
package sqldatacheck

import "sync/atomic"

// Source returns the check the node behind kv makes before it stores SQL
// data, or nil when it knows none; the service package registers it.
type Source func(kv any) func() error

var source atomic.Pointer[Source]

// Register installs the service package's source.
func Register(s Source) { source.Store(&s) }

// Of returns the check of the node that kv, its own key-value service, writes
// to: nil from the check admits the write, and the feature is then recorded.
// Of returns nil when no source is registered or the source knows no check.
func Of(kv any) func() error {
	s := source.Load()
	if s == nil {
		return nil
	}
	return (*s)(kv)
}
