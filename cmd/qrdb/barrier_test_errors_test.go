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

//go:build !integration

// barrier_test_errors_test.go holds the barrier test sentinel shared by
// barrier_cmd_test.go (!integration) and bindings_seal_test.go
// (qrdb_embedded && !integration). Its constraint is the union of both
// callers', so no tag set deletes it while keeping a caller.
package main

import "errors"

// errBarrierTest is a sentinel error returned by mock barrier functions.
var errBarrierTest = errors.New("barrier test failure")
