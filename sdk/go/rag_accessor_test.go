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

//go:build qrdb_vector

package sdk_test

import "testing"

func TestClient_RAG_ReturnsTheTransport(t *testing.T) {
	c, tr := newEmbeddedClient(t)

	if got := c.RAG(); any(got) != any(tr) {
		t.Fatalf("RAG = %T, want the embedded transport", got)
	}
}
