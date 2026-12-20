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

package builtinmethod

import (
	"errors"
	"strings"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// refusal asserts RuleRefusal(method) is a *ratelimit.BuiltinMethodRuleError
// naming method and returns it.
func refusal(t *testing.T, method string) *ratelimit.BuiltinMethodRuleError {
	t.Helper()
	var e *ratelimit.BuiltinMethodRuleError
	err := RuleRefusal(method)
	if !errors.As(err, &e) {
		t.Fatalf("RuleRefusal(%s) = %T(%v), want *ratelimit.BuiltinMethodRuleError", method, err, err)
	}
	if e.Method != method {
		t.Fatalf("RuleRefusal(%s).Method = %q, want the method", method, e.Method)
	}
	return e
}

// TestRuleRefusal_BuiltinNamesItsPermission: a rule on an authenticated
// built-in is refused with the permission its descriptor carries, the name a
// rule for it takes instead.
func TestRuleRefusal_BuiltinNamesItsPermission(t *testing.T) {
	method := pb.QRDBService_Put_FullMethodName
	want, ok := authmw.LookupGRPCFromDescriptor(method)
	if !ok || want == "" {
		t.Fatalf("LookupGRPCFromDescriptor(%s) = %q, %v: want the method's permission", method, want, ok)
	}
	e := refusal(t, method)
	if e.Permission != want || e.ServiceThrottled {
		t.Fatalf("RuleRefusal(%s) = {Permission: %q, ServiceThrottled: %v}, want {%q, false}", method, e.Permission, e.ServiceThrottled, want)
	}
}

// TestRuleRefusal_PublicVerbs: a public built-in names the permission its
// transports charge by source address (publicverbs.Table), and one the table
// names no permission for says its own service throttles it.
func TestRuleRefusal_PublicVerbs(t *testing.T) {
	for _, v := range publicverbs.Verbs {
		names := publicverbs.Table[v]
		method := "/" + pb.QRDBService_ServiceDesc.ServiceName + "/" + names.GRPC
		t.Run(string(v), func(t *testing.T) {
			e := refusal(t, method)
			if e.Permission != names.RateLimit {
				t.Fatalf("Permission = %q, want %q", e.Permission, names.RateLimit)
			}
			if e.ServiceThrottled != (names.RateLimit == "") {
				t.Fatalf("ServiceThrottled = %v, want %v", e.ServiceThrottled, names.RateLimit == "")
			}
		})
	}
	e := refusal(t, "/"+pb.QRDBService_ServiceDesc.ServiceName+"/"+publicverbs.Table[publicverbs.VerbInvitationRedeem].GRPC)
	if !e.ServiceThrottled || !strings.Contains(e.Error(), "its own service throttles") {
		t.Fatalf("invitation redemption refusal = %q, want the service-throttled refusal", e.Error())
	}
}

// TestRuleRefusal_NotBuiltin: a method no built-in service declares is not
// refused: a module service in the built-in protobuf package (#2632), a
// module service in its own package, an unknown method of a built-in
// service, and a malformed name.
func TestRuleRefusal_NotBuiltin(t *testing.T) {
	pkg := string(builtinProtoFile.Package())
	for _, method := range []string{
		"/" + pkg + ".ModuleWidgets/Spin",
		"/" + pkg + ".ModuleWidgets/Put",
		"/acme.v1.Widgets/Spin",
		"/" + pb.QRDBService_ServiceDesc.ServiceName + "/NoSuchMethod",
		"/" + pb.QRDBService_ServiceDesc.ServiceName,
		"",
	} {
		if err := RuleRefusal(method); err != nil {
			t.Errorf("RuleRefusal(%q) = %v, want nil", method, err)
		}
	}
}
