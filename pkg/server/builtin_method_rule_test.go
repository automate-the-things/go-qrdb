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

package server

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/builtinrule"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestInit_InstallsBuiltinMethodRuleRefusal: linking pkg/server installs its
// classification as builtinrule.Refusal, the hook the node's sealed-window
// listener refuses through without importing the built-in descriptor itself
// (#2632): a built-in method is refused, a module method is not.
func TestInit_InstallsBuiltinMethodRuleRefusal(t *testing.T) {
	if builtinrule.Refusal == nil {
		t.Fatal("builtinrule.Refusal is nil after pkg/server's init")
	}
	var e *ratelimit.BuiltinMethodRuleError
	if err := builtinrule.Refusal(pb.QRDBService_Put_FullMethodName); !errors.As(err, &e) || e.Method != pb.QRDBService_Put_FullMethodName {
		t.Fatalf("Refusal(%s) = %T(%v), want *ratelimit.BuiltinMethodRuleError naming it", pb.QRDBService_Put_FullMethodName, err, err)
	}
	if err := builtinrule.Refusal("/acme.v1.Widgets/Spin"); err != nil {
		t.Fatalf("Refusal(module method) = %v, want nil", err)
	}
}
