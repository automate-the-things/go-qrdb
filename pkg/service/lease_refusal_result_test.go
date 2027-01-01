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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// A write the state machine refused for naming a lease it does not hold
// reaches the caller as the same typed not-found error the pre-proposal
// lease check returns, carrying the lease ID.
func TestCheckResultError_LeaseNotFoundRefusalIsTyped(t *testing.T) {
	err := checkResultError(sm.Result{Data: protocol.EncodeLeaseNotFoundError(9)})
	var nf *LeaseNotFoundError
	if !errors.As(err, &nf) || nf.LeaseID != 9 {
		t.Fatalf("checkResultError = %v, want *LeaseNotFoundError{LeaseID: 9}", err)
	}
	if !errors.Is(err, ErrNotStored) {
		t.Fatalf("checkResultError = %v, want it marked ErrNotStored: the apply refused before staging", err)
	}
}

// An ordinary invalid-kind refusal whose message happens to name a lease is
// not promoted to the typed error: the type comes from the marker, never
// from prose.
func TestCheckResultError_ProseNamingALeaseStaysRejected(t *testing.T) {
	err := checkResultError(sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid, "lease not found: 9")})
	var nf *LeaseNotFoundError
	if errors.As(err, &nf) {
		t.Fatalf("prose was classified as a lease-not-found refusal: %v", err)
	}
	var rejected *CommandRejectedError
	if !errors.As(err, &rejected) {
		t.Fatalf("checkResultError = %v, want *CommandRejectedError", err)
	}
}
