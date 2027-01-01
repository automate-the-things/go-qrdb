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

package quic

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire/dbwiretest"
)

// The Go SDK's Raft request -- every field, discovery blocks and their
// secrets included -- arrives through QUIC's request DTO as the configuration
// it describes. Unknown keys are refused, so a key the SDK misspells fails
// here instead of being dropped.
func TestDatabaseRaftRequest_GoSDKRequestReachesQUIC(t *testing.T) {
	body, err := json.Marshal(dbwiretest.FullRaftRequest())
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var req databaseRaftRequest
	if err := dec.Decode(&req); err != nil {
		t.Fatalf("QUIC cannot decode the Go SDK's Raft request: %v\n%s", err, body)
	}
	dbwiretest.AssertRaftConfig(t, "QUIC", req.toDomain())
}
