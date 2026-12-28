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

// Command leanroot is a client that imports the sdk/go root and nothing else
// from QRDB: the client handle, the closed-store error and the MCP error
// codes, the types every caller of a remote node names.
//
// It is the fixture of the lean-root build gate
// (test/buildgates/lean_root_test.go, `make check-lean-standalone`): whatever
// this program imports, every caller of the sdk/go root compiles, so the gate
// reads this package's import graph and fails when it reaches the protocol
// servers in pkg/server or pkg/api. Those live behind sdk/go/server.
//
// Usage:
//
//	leanroot
package main

import (
	"fmt"

	qrdb "github.com/jeremyhahn/go-qrdb/sdk/go"
)

func main() {
	var client *qrdb.Client
	fmt.Printf("client set: %t, closed-store error recognised: %t, MCP codes: %d\n",
		client != nil, qrdb.IsStorageClosed(qrdb.ErrStorageClosed), len(qrdb.MCPCodes()))
}
