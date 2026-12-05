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

package main

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	secure "github.com/jeremyhahn/go-qrdb/sdk/go/secure"
)

// executeRoot runs the qrdbd command tree with args and returns its error and
// everything it wrote to stdout and stderr.
func executeRoot(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := newRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(args)
	err := root.Execute()
	return out.String(), err
}

// A flag error is a usage error: qrdbd prints the usage text with it (#1914).
func TestRootCmd_UnknownFlagPrintsUsage(t *testing.T) {
	out, err := executeRoot(t, "start", "--no-such-flag")
	if err == nil {
		t.Fatal("start --no-such-flag: want an error, got nil")
	}
	if !strings.Contains(out, "Usage:") {
		t.Fatalf("start --no-such-flag: want the usage text, got %q", out)
	}
}

// A boot failure is a runtime error: start prints the error only, not the
// usage text after it (#1904, #1914).
func TestRootCmd_FailingStartDoesNotPrintUsage(t *testing.T) {
	bootErr := errors.New("boot refused")
	swapHardenSecureProcess(t, func(*slog.Logger) (secure.ProcessHardening, error) {
		return secure.ProcessHardened, bootErr
	})

	out, err := executeRoot(t, "start")
	if !errors.Is(err, bootErr) {
		t.Fatalf("start: want %v, got %v", bootErr, err)
	}
	if strings.Contains(out, "Usage:") {
		t.Fatalf("start failing its boot printed the usage text: %q", out)
	}
}
