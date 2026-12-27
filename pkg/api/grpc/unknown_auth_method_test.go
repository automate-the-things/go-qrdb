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

package grpc

import (
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// An unknown permitted-method token is a bad argument, not a server fault. It
// unwraps to a user.ValidationError, which the shared classification table
// (pkg/api/errclass) maps to InvalidArgument — so gRPC and unix answer
// InvalidArgument, and QUIC and MCP, which render the same class, answer
// their equivalents.
func TestUnknownAuthMethod_IsInvalidArgument(t *testing.T) {
	err := &user.UnknownAuthMethodError{Method: "totp"}
	if got := errclass.Classify(err); got != errclass.InvalidArgument {
		t.Errorf("errclass.Classify = %v, want InvalidArgument", got)
	}
	if got := ServiceErrorCode(err); got != codes.InvalidArgument {
		t.Errorf("ServiceErrorCode = %s, want InvalidArgument", got)
	}
}
