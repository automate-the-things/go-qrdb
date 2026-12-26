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

//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// TestMain removes the qrdbd and qrdb binaries the package's tests compiled
// through qrdbdharness.BuildBinary once every test has run. Their cache
// outlives each test, so no t.Cleanup can remove them, and each is a full
// race-built binary left in os.TempDir.
func TestMain(m *testing.M) {
	if os.Getenv(cliStallHelperEnv) == cliStallHelperMode {
		cliStallHelper()
	}
	code := m.Run()
	if err := qrdbdharness.RemoveBuilds(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}
