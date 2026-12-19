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
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/jeremyhahn/go-qrdb/internal/builtinrule"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// The server installs its built-in method rule classification for every
// check that refuses such a rule: its own start and the node's sealed-window
// listener (sdk/go/node), which links this package. The classification reads
// the built-in protobuf descriptor and the public-verb table, which live
// beneath pkg/api; keeping it here keeps them out of a lean standalone
// embedder's import graph (#2632).
func init() {
	builtinrule.Refusal = builtinMethodRuleRefusal
}

// builtinProtoFile declares the node's built-in services; a method of a
// service it declares is a built-in operation. A module may declare its own
// service in the same protobuf package in a file of its own: that service is
// not a built-in (#2632).
var builtinProtoFile = pb.File_pkg_api_grpc_proto_qrdbv1_qrdb_proto

// isBuiltinMethod reports whether method ("/package.Service/Method") names a
// method of a service the built-in protobuf file declares.
func isBuiltinMethod(method string) bool {
	service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	if !ok {
		return false
	}
	svcName := protoreflect.FullName(service)
	if svcName.Parent() != builtinProtoFile.Package() {
		return false
	}
	sd := builtinProtoFile.Services().ByName(svcName.Name())
	return sd != nil && sd.Methods().ByName(protoreflect.Name(name)) != nil
}

// builtinMethodRuleRefusal returns the refusal of a method rule on method
// when method is a method of a built-in service descriptor, and nil
// otherwise. A public built-in names the permission its transports charge by
// source address (publicverbs.Table), not its identity:public option, or says
// its own service throttles it when the table names no permission.
func builtinMethodRuleRefusal(method string) error {
	if !isBuiltinMethod(method) {
		return nil
	}
	for _, v := range publicverbs.Verbs {
		names := publicverbs.Table[v]
		if method == "/"+pb.QRDBService_ServiceDesc.ServiceName+"/"+names.GRPC {
			return &ratelimit.BuiltinMethodRuleError{Method: method, Permission: names.RateLimit, ServiceThrottled: names.RateLimit == ""}
		}
	}
	perm, _ := authmw.LookupGRPCFromDescriptor(method)
	return &ratelimit.BuiltinMethodRuleError{Method: method, Permission: perm}
}
