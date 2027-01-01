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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// LocalNodeID is the identity a standalone node names itself by in the
// barrier-key requests it makes: it has no Raft address to name itself by.
const LocalNodeID = "local"

// nodeIdentity is the name this node goes by in the barrier-key requests it
// makes: its Raft address, or LocalNodeID on a standalone node, whose
// LocalBackend has none.
func nodeIdentity(host service.Host) string {
	if host == nil || standaloneHost(host) {
		return LocalNodeID
	}
	return host.RaftAddress()
}

// standaloneHost reports whether host is a standalone node's LocalBackend.
func standaloneHost(host service.Host) bool {
	_, standalone := host.(*backend.LocalBackend)
	return standalone
}
