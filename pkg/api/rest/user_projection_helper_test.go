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

package rest

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// mustUserToResponse projects u with userToResponse, failing the test on a projection
// error, so a test about the projected fields reads one value.
func mustUserToResponse(t testing.TB, lister user.FactorLister, u *user.User) *userResponse {
	t.Helper()
	out, err := userToResponse(context.Background(), lister, u)
	if err != nil {
		t.Fatalf("userToResponse() error = %v", err)
	}
	return out
}
