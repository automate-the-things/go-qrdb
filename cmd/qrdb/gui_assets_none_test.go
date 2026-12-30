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

//go:build desktop && !qrdb_console && !integration

package main

import (
	"errors"
	"strings"
	"testing"
)

// TestLaunchGUI_NoConsoleAssets: a desktop build without the console's
// front end refuses at once, naming the console repository, and does not
// fall through to the CLI as the non-desktop stub does.
func TestLaunchGUI_NoConsoleAssets(t *testing.T) {
	err := launchGUI(testLogger(t), "")
	if !errors.Is(err, errConsoleNotBuilt) {
		t.Fatalf("expected errConsoleNotBuilt, got %v", err)
	}
	var unavail *GUIUnavailableError
	if errors.As(err, &unavail) {
		t.Fatal("a desktop build must not report GUIUnavailableError")
	}
	if !strings.Contains(err.Error(), "github.com/automate-the-things/qrdb-console") {
		t.Fatalf("error does not name the console repository: %q", err)
	}
}
