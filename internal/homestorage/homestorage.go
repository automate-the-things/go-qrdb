// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
