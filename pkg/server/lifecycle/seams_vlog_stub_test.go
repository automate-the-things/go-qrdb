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

//go:build !qrdb_vlog

package lifecycle_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// TestBuildServices_NoLogServiceWithoutTheVerifiableLog: a build without the
// verifiable log composes no log service.
func TestBuildServices_NoLogServiceWithoutTheVerifiableLog(t *testing.T) {
	if node := buildSeamNode(t, lifecycle.Infra{}); node.Log != nil {
		t.Fatal("Log is composed in a build without the verifiable log")
	}
}
