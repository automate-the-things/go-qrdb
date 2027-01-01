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

package service

import (
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// indexedWriteCommand puts cmd, a complete write command of one key, into the
// indexed form (protocol.OpIndexedWrite), so that the key's index entries move
// in the commit that holds the record. On a gated host it returns cmd unchanged
// until featuregate.IndexedWrites is enabled for the group: a replica that
// predates the form would refuse it while its peers apply it. A host without a
// gate has every replica running this binary and gets the form at once.
//
// The write's guard goes around the form (see guardCommand), so a caller wraps
// its command here before it proposes it.
func indexedWriteCommand(host Host, shardID uint64, cmd []byte) ([]byte, error) {
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.IndexedWrites) {
		return cmd, nil
	}
	return protocol.EncodeIndexedWrite(cmd)
}
