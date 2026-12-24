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

package dbwire_test

import (
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// A database's storage codec is reported on every transport, in both wire
// shapes. QUIC and MCP reported it while they sent the internal record; the
// shared converter dropped it everywhere.
func TestInfo_ReportsTheStorageCodec(t *testing.T) {
	in := &database.DatabaseInfo{Name: "coded", StorageCodec: "msgpack"}

	encoded, err := json.Marshal(dbwire.Info(in))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"storageCodec":"msgpack"`) {
		t.Fatalf("JSON shape = %s, want storageCodec msgpack", encoded)
	}

	encoded, err = protojson.Marshal(dbwire.InfoProto(in))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ReplaceAll(string(encoded), " ", ""), `"storageCodec":"msgpack"`) {
		t.Fatalf("protobuf shape = %s, want storageCodec msgpack", encoded)
	}

	encoded, err = json.Marshal(dbwire.Info(&database.DatabaseInfo{Name: "plain"}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "storageCodec") {
		t.Fatalf("a database with the default codec reports one: %s", encoded)
	}
}
