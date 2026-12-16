// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package quic

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// registerModules projects each registered capability module's gRPC
// service(s) onto the QUIC frame dispatch table. The module's RegisterGRPC
// hook is the source: every unary method it registers is derived onto QUIC,
// so a module that implements only RegisterGRPC answers here too (row
// module-single-descriptor). RegisterQUIC then runs on the same registrar,
// for a module that registers more over QUIC; a method it registers that
// RegisterGRPC already derived for this module is skipped, so a module whose
// RegisterQUIC delegates to RegisterGRPC registers each method once.
// buildHandlers calls this after every built-in handler is registered: a
// module's frame key is always a full gRPC method name
// ("/package.Service/Method"), which can never collide with a built-in's
// dot-separated key ("kv.Put") -- the two key shapes are disjoint by
// construction -- while a module-vs-module duplicate still fails
// construction loudly through the same s.handle -> methodPerms registry the
// built-ins use.
func (s *Server) registerModules() {
	for _, m := range s.modules {
		reg := &moduleGRPCRegistrar{s: s, module: m, derived: make(map[string]struct{})}
		m.RegisterGRPC(reg)
		reg.fromQUICHook = true
		m.RegisterQUIC(reg)
	}
}

// moduleGRPCRegistrar is the grpc.ServiceRegistrar the QUIC server hands to
// one module's ServiceModule.RegisterGRPC and then RegisterQUIC. It projects every unary method
// the module registers onto the native QUIC frame protocol: see
// RegisterService. module is the registering module itself, consulted only
// to check apimodule.GRPCPublicMethodLister for the public-method carve-out
// RegisterService documents. derived holds the full method names (and the
// "/" + service names, for the streaming log) the module's RegisterGRPC pass
// registered; fromQUICHook is set for the RegisterQUIC pass, which skips
// those, so the same method registered by both hooks is one frame handler.
// A duplicate within one pass still panics in s.handle.
type moduleGRPCRegistrar struct {
	s            *Server
	module       apimodule.ServiceModule
	derived      map[string]struct{}
	fromQUICHook bool
}

// RegisterService implements grpc.ServiceRegistrar. For each unary method in
// desc, it registers a frame handler keyed by the method's full gRPC name
// ("/" + desc.ServiceName + "/" + MethodName) -- the identical string
// grpc.UnaryServerInfo.FullMethod carries on the gRPC and unix transports --
// and resolves the method's required permission from the SAME
// (qrdb.v1.permission) proto descriptor option RegisterGRPC's methods
// authorize against, so a module declares its permission exactly once. A
// method whose descriptor carries no permission option is registered with an
// empty permission, which s.handle's underlying registry rejects by
// panicking at construction -- the QUIC transport's default-deny startup
// assertion, symmetric with the REST route walk and the gRPC/unix
// interceptor's runtime denial of an undeclared method.
//
// The one exception is a method the module also declares through
// apimodule.GRPCPublicMethodLister. It is registered public
// (handlePublicIf): served with no client certificate, skipping both
// authentication and authorization, exactly as the gRPC and unix transports
// serve it after reading the same declaration into
// AuthMiddleware.RegisterPublicGRPCMethods, and as REST serves a module's
// HandlePublic route. The declaration wins over a (qrdb.v1.permission) option
// the method also carries, as it does on gRPC, so a module's public set is
// one list that every transport reads (docs/api-server/api.md, "Public
// operations").
//
// Streaming methods (desc.Streams) are NOT projected: the native QUIC frame
// protocol has no generic streaming path (its one streaming operation, KV
// Watch, is hand-built, not derived from a grpc.ServiceDesc), so a module's
// streaming RPCs stay unreachable over QUIC. This is logged, not fatal --
// the module's unary methods still deserve to be reachable.
func (r *moduleGRPCRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	serviceKey := "/" + desc.ServiceName
	_, serviceDerived := r.derived[serviceKey]
	if !r.fromQUICHook {
		r.derived[serviceKey] = struct{}{}
	}
	if len(desc.Streams) > 0 && (!r.fromQUICHook || !serviceDerived) {
		skipped := make([]string, len(desc.Streams))
		for i, sd := range desc.Streams {
			skipped[i] = "/" + desc.ServiceName + "/" + sd.StreamName
		}
		slog.Warn("quic: module streaming methods are not projected onto the native QUIC frame protocol",
			"service", desc.ServiceName, "methods", skipped)
	}

	for _, md := range desc.Methods {
		fullMethod := "/" + desc.ServiceName + "/" + md.MethodName
		if r.fromQUICHook {
			if _, ok := r.derived[fullMethod]; ok {
				// RegisterGRPC already derived this method for this
				// module: the RegisterQUIC hook delegates to it.
				continue
			}
		} else {
			r.derived[fullMethod] = struct{}{}
		}
		r.checkFrameKey(fullMethod)
		h := projectGRPCMethod(fullMethod, impl, md)
		perm, _ := authmw.LookupGRPCFromDescriptor(fullMethod)
		_, soGated := authmw.SOPermissions[perm]
		// A method the module declares public is served without
		// authentication, read from the same GRPCPublicMethodLister the gRPC
		// and unix transports feed into RegisterPublicGRPCMethods: one
		// declaration, one public set on every transport. As on gRPC, the
		// declaration wins over any (qrdb.v1.permission) option the method
		// also carries -- except a Security Officer permission, which the
		// public path would skip and the gRPC SO interceptor still enforces
		// from the descriptor: that conflict fails construction.
		if r.declaredPublic(fullMethod) {
			if soGated {
				panic(fmt.Sprintf("quic: module %s declares %s public, but its (qrdb.v1.permission) option %s requires Security Officer authorization",
					r.module.Name(), fullMethod, perm))
			}
			r.s.handlePublicIf(true, fullMethod, h)
			continue
		}
		if soGated {
			r.registerSOPINCarrier(fullMethod, perm)
		}
		r.s.handle(fullMethod, perm, h)
	}
}

// checkFrameKey fails construction when a derived method's frame key, its
// full gRPC method name, is longer than a QUIC frame can carry
// (wire.MaxMethodLen): request encoding and decoding would both refuse it,
// so the method would be registered but unreachable.
func (r *moduleGRPCRegistrar) checkFrameKey(fullMethod string) {
	if len(fullMethod) > wire.MaxMethodLen {
		panic(fmt.Sprintf("quic: module %s method %s is %d bytes, over the QUIC frame method limit of %d bytes",
			r.module.Name(), fullMethod, len(fullMethod), wire.MaxMethodLen))
	}
}

// registerSOPINCarrier records the request message of a derived method whose
// permission the SO dual-factor gate covers, so enforceSOGate reads the SO
// PIN from its so_pin field as it does for a built-in gated method
// (soPINCarriers). A QUIC frame has no header section, so a gated method
// whose request has no string so_pin field could never present a PIN and
// would be refused on every call: that fails construction instead.
func (r *moduleGRPCRegistrar) registerSOPINCarrier(fullMethod string, perm permission.Permission) {
	input := requestDescriptor(fullMethod)
	if input == nil {
		panic(fmt.Sprintf("quic: module %s method %s requires Security Officer permission %s, but its request descriptor is not in the proto registry",
			r.module.Name(), fullMethod, perm))
	}
	fd := input.Fields().ByName(soPINField)
	if fd == nil || fd.Kind() != protoreflect.StringKind || fd.Cardinality() == protoreflect.Repeated {
		panic(fmt.Sprintf("quic: module %s method %s requires Security Officer permission %s, but its request %s has no string %s field to carry the SO PIN on QUIC",
			r.module.Name(), fullMethod, perm, input.FullName(), soPINField))
	}
	if r.s.moduleSOPINCarriers == nil {
		r.s.moduleSOPINCarriers = make(map[string]protoreflect.MessageDescriptor)
	}
	r.s.moduleSOPINCarriers[fullMethod] = input
}

// requestDescriptor resolves the request message descriptor of a full gRPC
// method name ("/package.Service/Method") through the global proto registry,
// the same registry the (qrdb.v1.permission) option is read from. Nil means
// the method is not registered there.
func requestDescriptor(fullMethod string) protoreflect.MessageDescriptor {
	name := strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", ".")
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return nil
	}
	md, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		return nil
	}
	return md.Input()
}

// declaredPublic reports whether the registering module declares fullMethod
// through the optional apimodule.GRPCPublicMethodLister extension.
func (r *moduleGRPCRegistrar) declaredPublic(fullMethod string) bool {
	lister, ok := r.module.(apimodule.GRPCPublicMethodLister)
	if !ok {
		return false
	}
	return slices.Contains(lister.PublicGRPCMethods(), fullMethod)
}

// projectGRPCMethod adapts one grpc.MethodDesc into a QUIC methodHandler: it
// decodes the frame payload into the request message the generated Handler
// allocates, invokes the module's own implementation with no interceptor
// (the dispatch loop already authenticated and authorized the frame via
// s.authorize before calling this handler, so a second authorization pass
// would be redundant), and encodes the returned response message back to
// the frame payload.
func projectGRPCMethod(fullMethod string, impl any, md grpc.MethodDesc) methodHandler {
	return func(ctx context.Context, payload []byte) ([]byte, error) {
		dec := func(v any) error {
			msg, ok := v.(proto.Message)
			if !ok {
				return &ModuleMethodRequestTypeError{Method: fullMethod}
			}
			if err := proto.Unmarshal(payload, msg); err != nil {
				return &UnmarshalError{Err: err}
			}
			return nil
		}

		out, err := md.Handler(impl, ctx, dec, nil)
		if err != nil {
			return nil, err
		}

		msg, ok := out.(proto.Message)
		if !ok {
			return nil, &ModuleMethodResponseTypeError{Method: fullMethod}
		}

		resp, err := proto.Marshal(msg)
		if err != nil {
			return nil, &MarshalError{Err: err}
		}
		return resp, nil
	}
}
