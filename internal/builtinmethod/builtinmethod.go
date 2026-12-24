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

// Package builtinmethod classifies a method rate-limit rule on a built-in
// operation (plan 2357, #2632). The multi-protocol server's start
// (pkg/server) and the MCP listener's own check (pkg/api/mcp), which runs on
// middleware the node, a WithMCPServerOptions option or a standalone embedder
// gave it, both refuse such a rule with the same
// *ratelimit.BuiltinMethodRuleError, naming the permission or service
// throttle that applies instead. pkg/server installs RuleRefusal as
// internal/builtinrule.Refusal for the node's sealed-window listener.
//
// It reads the built-in protobuf descriptor and the public-verb table
// beneath pkg/api, which a lean standalone embedder must not import
// (test/buildgates TestLeanStandaloneImportGraph): only pkg/server and
// pkg/api/mcp, which import both already, import it.
package builtinmethod

import (
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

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

// RuleRefusal returns the refusal of a method rule on method when method is
// a method of a built-in service descriptor, and nil otherwise. A public
// built-in names the permission its transports charge by source address
// (publicverbs.Table), not its identity:public option, or says its own
// service throttles it when the table names no permission.
func RuleRefusal(method string) error {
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
