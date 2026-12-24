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
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/wiring"
)

// RecordSeparationPosture records the separation-of-duties posture this node
// resolves from configured in the replicated system record
// wiring.SeparationPostureKey, through the node's KV service, and emits one
// audit event to sink when it differs from the recorded one or none is
// recorded. It is wiring.RecordSeparationPosture over this node's store; the
// daemon and sdk/go/node both call it once first boot has run.
func (n *Node) RecordSeparationPosture(ctx context.Context, sink audit.AuditLogger, configured bool) (bool, error) {
	return wiring.RecordSeparationPosture(ctx, newKVStoreAdapter(n.KV, nil), sink, configured)
}
