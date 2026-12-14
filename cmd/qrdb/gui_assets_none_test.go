// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
