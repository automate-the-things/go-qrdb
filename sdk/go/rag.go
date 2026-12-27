//go:build qrdb_vector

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

package sdk

import "github.com/jeremyhahn/go-qrdb/sdk/go/transport"

// RAG returns a RAGClient for retrieval-augmented-generation operations.
// Only available under the qrdb_vector build tag. Returns nil when the
// active transport does not implement transport.RAGClient; callers should
// nil-check the result and fall back appropriately (see
// Client.UserAuthFactors for the established pattern).
func (c *Client) RAG() transport.RAGClient {
	if rc, ok := c.transport.(transport.RAGClient); ok {
		return rc
	}
	return nil
}
