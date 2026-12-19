// Copyright (c) 2025 Automate The Things, LLC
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

package errclass_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestClassify_OuterErrorDecidesOverTheOutcomesCause answers an index
// compensation failure whose cause is an outage as DataLoss even when the
// outage's own diagnostic cause (seal.ErrSealed) matches an earlier row: the
// outcome's cause never answers, and the error that wraps the outcome from
// outside still decides.
func TestClassify_OuterErrorDecidesOverTheOutcomesCause(t *testing.T) {
	if errclass.Classify(seal.ErrSealed) == errclass.DataLoss {
		t.Fatal("seal.ErrSealed is DataLoss on its own; the case proves nothing")
	}
	err := &user.IndexCompensationError{Op: "update", Cause: &seal.BarrierKeyUnavailableError{
		Barrier: "tenant/t",
		Err:     seal.ErrSealed,
	}}
	if got := errclass.Classify(err); got != errclass.DataLoss {
		t.Fatalf("Classify = %v, want DataLoss", got)
	}
}

// TestClassify_DelegatingWrapperKeepsTheOutage answers an outage wrapped by
// a *errors.QRDBError, whose Is delegates to its cause, as the outage even
// when the outage's diagnostic cause is a refusal: the wrapper matches the
// refusal only through the outage, so the outage is the outermost outcome.
func TestClassify_DelegatingWrapperKeepsTheOutage(t *testing.T) {
	err := &dberrors.QRDBError{Code: dberrors.ErrUnknown, Op: "unseal", Err: &seal.BarrierKeyUnavailableError{
		Barrier: "tenant/t",
		Err:     seal.ErrBarrierKeyRefused,
	}}
	if got := errclass.Classify(err); got != errclass.Unavailable {
		t.Fatalf("Classify = %v, want Unavailable", got)
	}
	reason, _, ok := errclass.Refusal(err)
	if !ok || reason != transport.ReasonBarrierKeyUnavailable {
		t.Fatalf("Refusal reason = %q, %v; want %q", reason, ok, transport.ReasonBarrierKeyUnavailable)
	}
}

// TestClassify_DelegatingWrapperIsNotTheOutcome reads the outcome where it
// is, not at a *errors.QRDBError whose Is delegates down to it: an index
// compensation failure between the two still decides DataLoss, however the
// outage's own cause (seal.ErrSealed) classifies.
func TestClassify_DelegatingWrapperIsNotTheOutcome(t *testing.T) {
	err := &dberrors.QRDBError{Code: dberrors.ErrUnknown, Op: "update", Err: &user.IndexCompensationError{
		Op: "update",
		Cause: &seal.BarrierKeyUnavailableError{
			Barrier: "tenant/t",
			Err:     seal.ErrSealed,
		},
	}}
	if got := errclass.Classify(err); got != errclass.DataLoss {
		t.Fatalf("Classify = %v, want DataLoss", got)
	}
}
