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
	"context"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// mustUserToProto projects u with userToProto, failing the test on a projection
// error, so a test about the projected fields reads one value.
func mustUserToProto(t testing.TB, lister user.FactorLister, u *user.User) *pb.UserResponse {
	t.Helper()
	out, err := userToProto(context.Background(), lister, u)
	if err != nil {
		t.Fatalf("userToProto() error = %v", err)
	}
	return out
}
