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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/invite"
)

// TestClassify_InviteReissueConflict: a re-invitation that lost the race to
// another is an aborted write the caller may retry, not the internal error an
// unclassified error gets -- bare or wrapped.
func TestClassify_InviteReissueConflict(t *testing.T) {
	for _, err := range []error{
		invite.ErrReissueConflict,
		errors.Join(errors.New("reinvite"), invite.ErrReissueConflict),
	} {
		if got := Classify(err); got != Aborted {
			t.Errorf("Classify(%v) = %v, want Aborted", err, got)
		}
	}
}
