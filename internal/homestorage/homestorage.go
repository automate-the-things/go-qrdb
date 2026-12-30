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

// Package homestorage carries a node's storage section to the standalone
// homes lifecycle.AttachLocalTenantHomes opens, inside the module only: the
// daemon and the embedded node record it on their lifecycle node before
// they attach the homes, and neither lifecycle.Infra nor the attachment's
// exported signature names it. It also names the engines of an open home
// that the lifecycle package lends to the service registry (Opener).
package homestorage

import (
	"sync/atomic"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// Setter records storage on a node; the lifecycle package registers it.
type Setter func(node any, storage qrdbconfig.StorageConfig) bool

var setter atomic.Pointer[Setter]

// Register installs the lifecycle package's setter.
func Register(s Setter) { setter.Store(&s) }

// Set records storage on node, a *lifecycle.Node, for the standalone homes
// its AttachLocalTenantHomes opens. It reports false when node is not a
// lifecycle node or no setter is registered, so the homes open with the
// default storage section.
func Set(node any, storage qrdbconfig.StorageConfig) bool {
	s := setter.Load()
	if s == nil {
		return false
	}
	return (*s)(node, storage)
}
