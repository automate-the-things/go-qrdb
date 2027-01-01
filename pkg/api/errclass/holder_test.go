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

package errclass

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_HolderConditions pins the class of each share-holder, quorum
// and envelope condition, which every transport renders from this table.
func TestClassify_HolderConditions(t *testing.T) {
	cases := []struct {
		err  error
		want Class
	}{
		// A holder whose factor proof failed is refused, not merely
		// unauthenticated: the holder row wins over the factor's own error.
		{&seal.HolderAuthenticationError{Holder: "a", Err: &authfactors.VerificationFailedError{}}, PermissionDenied},
		{&seal.HolderAlreadySubmittedError{Holder: "a"}, AlreadyExists},
		// A rekey that would break the quorum is a precondition, not the
		// invalid threshold it also matches.
		{&seal.RevocationBreaksQuorumError{Remaining: 1, Threshold: 2}, FailedPrecondition},
		{seal.ErrQuorumRoundInProgress, AlreadyExists},
		{seal.ErrShamirInitializeRequiresHolders, FailedPrecondition},
		{seal.ErrShamirUnsealRequiresQuorum, Unprocessable},
		{seal.ErrRestartRequired, FailedPrecondition},
		// A Shamir init's second request echoed another split than the one
		// this node prepared, directly or wrapped by the transport.
		{&seal.PreparedShamirMismatchError{Field: "roster"}, FailedPrecondition},
		{fmt.Errorf("init: %w", &seal.PreparedShamirMismatchError{Field: "unseal key check"}), FailedPrecondition},
		// A failed rollback outranks the distribution failure it wraps.
		{&seal.ShamirInitRollbackError{Distribution: &seal.HolderCountMismatchError{Want: 3, Enrolled: 2}, Rollback: errors.New("x")}, Internal},
		{ceremony.ErrSelfEnrolment, PermissionDenied},
		// Every holder the uninitialized barrier is split to is enrolled.
		{&ceremony.HolderLimitReachedError{Total: 3}, FailedPrecondition},
		{ceremony.ErrUnenrolInitialized, FailedPrecondition},
		{ceremony.ErrInitializationInProgress, Aborted},
		{&database.InvalidShamirSchemeError{SharesRequired: 2, SharesTotal: 256}, InvalidArgument},
		{ceremony.ErrNoPendingShare, NotFound},
		{ceremony.ErrShareExpired, Gone},
		{ceremony.ErrTooManyPendingChallenges, ResourceExhausted},
		{ceremony.ErrNoOfficers, InvalidArgument},
		{ceremony.ErrInvalidThreshold, InvalidArgument},
		{ceremony.ErrAlreadyInitialized, FailedPrecondition},
		{&ceremony.InvalidHolderNameError{Name: "a/b"}, InvalidArgument},
		{&keydelivery.UnsupportedKEMError{Name: "x"}, InvalidArgument},
		{&keydelivery.SuiteNotApprovedError{Name: "x"}, InvalidArgument},
		{&authfactors.FactorNotFoundError{Name: "piv"}, NotFound},
		{pin.ErrBackendNotConfigured, PreconditionFailed},
		{service.ErrCeremonyNotConfigured, Unprocessable},
		{service.ErrNilRequest, InvalidArgument},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("Classify(%T %v) = %v, want %v", tc.err, tc.err, got, tc.want)
		}
	}
}

// TestClassify_HolderRowsDoNotClaimOtherErrors confirms an unrelated error
// stays unclassified rather than falling into a holder row.
func TestClassify_HolderRowsDoNotClaimOtherErrors(t *testing.T) {
	if got := Classify(errors.New("unrelated")); got != Unclassified {
		t.Fatalf("Classify(unrelated) = %v, want Unclassified", got)
	}
}
