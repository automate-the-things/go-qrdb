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

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

// TestCeremonySignCSR_CorrectPINIsNotStarved: only failed SO PIN checks
// count against the endpoint. A legitimate officer signing many CSRs in a
// row -- or signing while anonymous callers send requests that never reach a
// PIN check -- is never refused for volume alone.
func TestCeremonySignCSR_CorrectPINIsNotStarved(t *testing.T) {
	// go-qrdb#548: sign-csr is HOLDER-only (so, custodian) and
	// PreOperationalOnly, so this must land -- and stay -- in
	// StateEnrolling (an M-of-N ceremony) rather than the single-admin
	// setup that used to drive it straight to StateOperational.
	e := newHolderSvcEnv(t, 2, 2)
	svc := e.cer
	ctx := context.Background()
	h1, h2 := newSvcHolder(t, "officer-1"), newSvcHolder(t, "officer-2")
	_, err := svc.CeremonyInitialize(adminCtx(), e.ca, &CeremonyInitializeOptions{
		SOPin: pintest.Seal(t, svcSOPIN), UserPin: pintest.Seal(t, "user-pin-1234"), Threshold: 2, Hostname: "db.example.com", AdminGenerate: true,
		Officers: []CeremonyOfficerConfig{
			{Username: h1.name, CSRPEM: string(h1.csr)},
			{Username: h2.name, CSRPEM: string(h2.csr)},
		},
	})
	require.NoError(t, err)
	for i := 0; i < 30; i++ {
		// Malformed requests that fail before the PIN is looked at.
		_, err := svc.CeremonySignCSR(ctx, "", pintest.Seal(t, "anything"), "csr", "so")
		require.Error(t, err)
	}
	for i := 0; i < 30; i++ {
		csrPEM := string(newTestOfficerCSR(t, "officer"))
		if _, err := svc.CeremonySignCSR(ctx, "officer", pintest.Seal(t, svcSOPIN), csrPEM, "so"); err != nil {
			t.Fatalf("correct-PIN signing %d: %v", i, err)
		}
	}
}
