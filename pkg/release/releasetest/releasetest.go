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

// Package releasetest lets a test run a node as another release: Set makes
// release.Version return a chosen release until its restore runs. It is for
// tests only and refuses outside a test binary, so the release package a
// production binary links exports no way to change the release it
// announces.
package releasetest

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/release/internal/overridestore"
)

// isTestBinary is testing.Testing, replaced by the test of Set's refusal
// outside a test binary.
var isTestBinary = testing.Testing

// Set makes release.Version return v until the returned restore function
// runs, which reinstates the release in effect before. It is safe to call
// while other goroutines read release.Version. It panics outside a test
// binary.
//
//	t.Cleanup(releasetest.Set("0.59.0-alpha"))
func Set(v string) (restore func()) {
	if !isTestBinary() {
		panic("releasetest: Set called outside a test binary")
	}
	return overridestore.Install(v)
}
