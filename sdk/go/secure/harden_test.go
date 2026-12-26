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

package secure_test

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	securesdk "github.com/jeremyhahn/go-qrdb/sdk/go/secure"
)

// HardenProcess reaches a consumer through the SDK with its opt-out and its
// typed refusal intact. Neither test lets the platform mechanism run: applying
// it would make this test binary non-dumpable for the rest of its life. The
// mechanism itself is proven from a subprocess in pkg/secure.

// The opt-out is honoured, or — under a FIPS build, which CI's FIPS 140-3 job
// runs this suite as — refused with the typed error. Both answers are asserted
// exactly; which one applies is the stack's own FIPS predicate, not a guess.
func TestHardenProcess_OptOutIsHonouredThroughTheSDK(t *testing.T) {
	t.Setenv(securesdk.AllowProcessInspectionEnv, "true")
	var out bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&out, nil))
	got, err := securesdk.HardenProcess(logger)
	if quicraftseal.FIPSEnabled() {
		var refused *securesdk.ProcessInspectionOptOutRefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("HardenProcess in FIPS mode = %v, %v; want *ProcessInspectionOptOutRefusedError", got, err)
		}
		return
	}
	if err != nil || got != securesdk.ProcessInspectionAllowed {
		t.Fatalf("HardenProcess = %v, %v; want %v, nil", got, err, securesdk.ProcessInspectionAllowed)
	}
	if !strings.Contains(out.String(), "level=WARN") ||
		!strings.Contains(out.String(), securesdk.AllowProcessInspectionEnv) {
		t.Fatalf("the opt-out must warn, naming the variable; got %q", out.String())
	}
}

func TestHardenProcess_MalformedOptOutIsATypedRefusalThroughTheSDK(t *testing.T) {
	t.Setenv(securesdk.AllowProcessInspectionEnv, "maybe")
	_, err := securesdk.HardenProcess(nil)
	var optErr *securesdk.ProcessInspectionOptOutError
	if !errors.As(err, &optErr) {
		t.Fatalf("HardenProcess = %v (%T), want *ProcessInspectionOptOutError", err, err)
	}
	var hardErr *securesdk.ProcessHardeningError
	if errors.As(err, &hardErr) {
		t.Fatalf("a malformed opt-out is not a platform refusal; got %v", err)
	}
}
