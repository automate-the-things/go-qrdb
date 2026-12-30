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

// Tests of the barrier recovery status command.
package main

import (
	"testing"
)

// ===========================================================================
// barrier.go — barrier recovery status
// ===========================================================================

func TestBarrierRecoveryStatusCmd_ViaRootCmd(t *testing.T) {
	root := newTestRootCmd(newMockKVService(), newMockAdminService())
	_, _ = executeCommand(root, "barrier", "recovery", "status")
}
