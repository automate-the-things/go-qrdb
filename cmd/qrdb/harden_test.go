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
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/secure"
)

// None of these tests lets the real mechanism run against this test binary: a
// non-dumpable process cannot be made dumpable again. pkg/secure proves the
// mechanism itself from a subprocess (go-qrdb#554).

// swapHardenProcess replaces the seam for one test.
func swapHardenProcess(t *testing.T, fn func(*slog.Logger) (secure.ProcessHardening, error)) {
	t.Helper()
	prev := hardenProcess
	hardenProcess = fn
	t.Cleanup(func() { hardenProcess = prev })
}

// The production seam must be the real hardening; a double that shipped would
// leave the desktop and CLI binary inspectable with nothing logged.
func TestHardenProcess_ProductionSeamIsSecureHardenProcess(t *testing.T) {
	if reflect.ValueOf(hardenProcess).Pointer() != reflect.ValueOf(secure.HardenProcess).Pointer() {
		t.Fatal("hardenProcess is not secure.HardenProcess")
	}
}

// run refuses to start, before the GUI/CLI branch, when hardening is refused.
func TestRun_HardeningRefusalExitsNonZero(t *testing.T) {
	orig := os.Args
	t.Cleanup(func() { os.Args = orig })
	os.Args = []string{"qrdb", "version"}

	refused := &secure.ProcessHardeningError{Mechanism: "test", Err: errors.New("operation not permitted")}
	called := false
	swapHardenProcess(t, func(logger *slog.Logger) (secure.ProcessHardening, error) {
		called = true
		if logger == nil {
			t.Error("hardenAtStartup must hand HardenProcess a logger")
		}
		return 0, refused
	})
	if code := run(); code != 1 {
		t.Fatalf("run() = %d after a hardening refusal, want 1", code)
	}
	if !called {
		t.Fatal("run() did not harden the process")
	}
}

// The opt-out warning goes to the writer hardenAtStartup is given (stderr in
// production), never to the CLI's stdout. It runs the REAL HardenProcess, which
// is safe here only because the opt-out skips the mechanism. Under a FIPS
// build (CI's FIPS 140-3 job runs this suite so) the opt-out is refused
// instead, and that answer is asserted exactly.
func TestHardenAtStartup_OptOutWarnsOnTheGivenWriter(t *testing.T) {
	t.Setenv(secure.AllowProcessInspectionEnv, "true")
	var out bytes.Buffer
	err := hardenAtStartup(&out)
	if seal.FIPSEnabled() {
		var refused *secure.ProcessInspectionOptOutRefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("hardenAtStartup in FIPS mode = %v; want *ProcessInspectionOptOutRefusedError", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("hardenAtStartup: %v", err)
	}
	if !strings.Contains(out.String(), "level=WARN") ||
		!strings.Contains(out.String(), secure.AllowProcessInspectionEnv) {
		t.Fatalf("the opt-out must warn on the given writer, naming the variable; got %q", out.String())
	}
}

// A malformed opt-out is refused through the real HardenProcess before any
// mechanism runs.
func TestHardenAtStartup_MalformedOptOutIsRefused(t *testing.T) {
	t.Setenv(secure.AllowProcessInspectionEnv, "perhaps")
	var optErr *secure.ProcessInspectionOptOutError
	if err := hardenAtStartup(&bytes.Buffer{}); !errors.As(err, &optErr) {
		t.Fatalf("hardenAtStartup = %v (%T), want *ProcessInspectionOptOutError", err, err)
	}
}
