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

package service_test

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// An unknown outcome is Unavailable whatever the batch answered: the cause it
// wraps, such as a leader that stepped down, never speaks for it.
func TestRedeemInvitationWithFactor_UnknownOutcomeIsUnavailable(t *testing.T) {
	for name, cause := range map[string]error{
		"store fault":         errors.New("connection reset"),
		"caller gone":         context.Canceled,
		"deadline":            context.DeadlineExceeded,
		"leader stepped down": &service.ProposeError{Err: &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{}}},
	} {
		if got := errclass.Classify(&user.CommitOutcomeUnknownError{ID: 7, Err: cause}); got != errclass.Unavailable {
			t.Errorf("%s: class = %v, want Unavailable", name, got)
		}
	}
}
