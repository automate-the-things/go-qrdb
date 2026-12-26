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
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// An unknown permitted-method token is answered 400 over REST, the same as
// any other user validation failure.
func TestUnknownAuthMethod_IsBadRequest(t *testing.T) {
	if got := ServiceErrorStatus(&user.UnknownAuthMethodError{Method: "totp"}); got != http.StatusBadRequest {
		t.Errorf("ServiceErrorStatus = %d, want 400", got)
	}
}
