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

package engine

import (
	"bytes"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// deleteRangeOps is the batch of opType deletes a range delete over keys
// stands for, in key order so the watch events it emits are too.
func deleteRangeOps(opType byte, keys [][]byte) []protocol.DecodedOp {
	slices.SortFunc(keys, bytes.Compare)
	ops := make([]protocol.DecodedOp, len(keys))
	for i, k := range keys {
		ops[i] = protocol.DecodedOp{Type: opType, Key: k}
	}
	return ops
}
