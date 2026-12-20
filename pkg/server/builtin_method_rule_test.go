// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
