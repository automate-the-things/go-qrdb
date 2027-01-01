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
