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

package rest

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/go-chi/chi/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// ModuleMethodDescriptorError is the construction-time refusal of a module
// unary method the REST server cannot derive a route for: its method
// descriptor is not in the protobuf registry (so there is no request message
// to transcode into and no permission option to read), or it carries no
// (qrdb.v1.permission) option and the module does not declare it public.
// NewServer panics with it, as the QUIC and MCP transports refuse the same
// method: no derived route is ever served without a permission.
type ModuleMethodDescriptorError struct {
	Module     string
	FullMethod string
	Reason     string
}

func (e *ModuleMethodDescriptorError) Error() string {
	return fmt.Sprintf("rest: module %q method %s: %s", e.Module, e.FullMethod, e.Reason)
}

// ModuleMethodResponseTypeError reports a module method handler that
// returned a value that is not a protobuf message: the module's
// grpc.ServiceDesc does not match its generated code.
type ModuleMethodResponseTypeError struct {
	FullMethod string
}

func (e *ModuleMethodResponseTypeError) Error() string {
	return "rest: module method " + e.FullMethod + ": response is not a protobuf message"
}

// ModuleMethodRequestTypeError reports a module method handler that asked
// the derived route to decode its request into a value that is not a
// protobuf message.
type ModuleMethodRequestTypeError struct {
	FullMethod string
}

func (e *ModuleMethodRequestTypeError) Error() string {
	return "rest: module method " + e.FullMethod + ": request is not a protobuf message"
}

// ModuleMethodCallError is a module method's own refusal, answered on its
// derived route. A gRPC status the handler returned decides the HTTP status
// through the status's class (moduleGRPCCodeClass), as the other transports
// render the same refusal; any other error is classified as every REST
// handler's is.
type ModuleMethodCallError struct {
	FullMethod string
	Err        error
}

func (e *ModuleMethodCallError) Error() string {
	if st, ok := status.FromError(e.Err); ok && st.Code() != codes.Unknown {
		return "module method " + e.FullMethod + ": " + st.Message()
	}
	return "module method " + e.FullMethod + ": " + e.Err.Error()
}

func (e *ModuleMethodCallError) Unwrap() error { return e.Err }

// ErrorClass classes the refusal by its gRPC status code, or by the class
// of the cause when it carries no status.
func (e *ModuleMethodCallError) ErrorClass() errclass.Class {
	if st, ok := status.FromError(e.Err); ok && st.Code() != codes.Unknown {
		if c, known := moduleGRPCCodeClass[st.Code()]; known {
			return c
		}
		return errclass.Unclassified
	}
	return errclass.Classify(e.Err)
}

// ErrorClass reports a request that does not fit its route's rule: the
// caller's input is wrong, so it is a 400.
func (e *ModuleRESTRequestError) ErrorClass() errclass.Class { return errclass.InvalidArgument }

var (
	_ errclass.Classed = (*ModuleMethodCallError)(nil)
	_ errclass.Classed = (*ModuleRESTRequestError)(nil)
)

// moduleGRPCCodeClass is the class of each gRPC status code a module
// handler may return: the inverse of the gRPC transport's class-to-code
// table, so a module refusal answers REST with the status a built-in
// refusal of the same class answers.
var moduleGRPCCodeClass = map[codes.Code]errclass.Class{
	codes.Canceled:           errclass.Canceled,
	codes.Unknown:            errclass.Unclassified,
	codes.InvalidArgument:    errclass.InvalidArgument,
	codes.DeadlineExceeded:   errclass.DeadlineExceeded,
	codes.NotFound:           errclass.NotFound,
	codes.AlreadyExists:      errclass.AlreadyExists,
	codes.PermissionDenied:   errclass.PermissionDenied,
	codes.ResourceExhausted:  errclass.ResourceExhausted,
	codes.FailedPrecondition: errclass.FailedPrecondition,
	codes.Aborted:            errclass.Aborted,
	codes.OutOfRange:         errclass.OutOfRange,
	codes.Unimplemented:      errclass.Unimplemented,
	codes.Internal:           errclass.Internal,
	codes.Unavailable:        errclass.Unavailable,
	codes.DataLoss:           errclass.DataLoss,
	codes.Unauthenticated:    errclass.Unauthenticated,
}

// registerModuleRPCRoutes derives the REST routes of every unary method of
// every gRPC service m registers through RegisterGRPC: the routes its
// google.api.http rule names, or POST /<package.Service>/<Method> without
// one (deriveModuleRESTBindings). Each route is registered through route
// (the server's permission-recording helper, with the module's auth
// fallback when it has one) under the method's (qrdb.v1.permission)
// option, the one declaration the gRPC, unix, QUIC and MCP transports
// authorize the method against, or through s.public for a method the
// module declares public. NewServer calls it after m.RegisterHTTP: a route
// the module registered by hand on the same method and pattern is the
// module's REST code for that method and stays; a derived route that any
// other registration holds fails construction with *RouteCollisionError.
func (s *Server) registerModuleRPCRoutes(m apimodule.ServiceModule, route func(method, pattern string, perm permission.Permission, h http.HandlerFunc)) {
	m.RegisterGRPC(&moduleRouteRegistrar{s: s, module: m, route: route})
}

// moduleRouteRegistrar is the grpc.ServiceRegistrar the REST server hands
// to a module's RegisterGRPC to read its service descriptors. It serves
// nothing itself: every unary method becomes REST routes on the server.
type moduleRouteRegistrar struct {
	s      *Server
	module apimodule.ServiceModule
	route  func(method, pattern string, perm permission.Permission, h http.HandlerFunc)
}

// RegisterService implements grpc.ServiceRegistrar. Streaming methods get
// no route (module-quic-streaming, #2359, owns streams).
func (r *moduleRouteRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	if len(desc.Streams) > 0 {
		skipped := make([]string, len(desc.Streams))
		for i, sd := range desc.Streams {
			skipped[i] = "/" + desc.ServiceName + "/" + sd.StreamName
		}
		slog.Warn("rest: module streaming methods get no REST route",
			"module", r.module.Name(), "service", desc.ServiceName, "methods", skipped)
	}
	for _, md := range desc.Methods {
		r.registerMethod("/"+desc.ServiceName+"/"+md.MethodName, impl, md)
	}
}

// registerMethod registers the routes of one unary method, panicking with a
// typed error when the method cannot be derived.
func (r *moduleRouteRegistrar) registerMethod(fullMethod string, impl any, md grpc.MethodDesc) {
	public := r.declaredPublic(fullMethod)
	method, err := lookupModuleMethodDescriptor(fullMethod)
	if err != nil {
		if public {
			// A public method whose descriptor is not registered has no
			// request message to transcode into: it gets no REST route, so
			// it stays unreachable on REST rather than served half-decoded.
			slog.Warn("rest: public module method has no registered descriptor; no REST route derived",
				"module", r.module.Name(), "method", fullMethod, "error", err)
			return
		}
		panic(&ModuleMethodDescriptorError{Module: r.module.Name(), FullMethod: fullMethod, Reason: err.Error()})
	}
	var perm permission.Permission
	if !public {
		p, ok := authmw.LookupGRPCFromDescriptor(fullMethod)
		if !ok || p == "" {
			panic(&ModuleMethodDescriptorError{
				Module: r.module.Name(), FullMethod: fullMethod,
				Reason: "no (qrdb.v1.permission) option and not declared public",
			})
		}
		perm = p
	}
	bindings, err := deriveModuleRESTBindings(method)
	if err != nil {
		panic(err)
	}
	for _, b := range bindings {
		if r.ownHandRoute(b.HTTPMethod, b.Pattern) {
			continue
		}
		h := r.s.moduleRPCRouteHandler(b, impl, md)
		if public {
			r.s.public(b.HTTPMethod, b.Pattern, h)
			continue
		}
		r.route(b.HTTPMethod, b.Pattern, perm, h)
	}
}

// ownHandRoute reports whether the module itself already registered method
// and pattern through RegisterHTTP: its own REST code for the method.
func (r *moduleRouteRegistrar) ownHandRoute(method, pattern string) bool {
	holder, taken := r.s.routeOwners[authmw.RESTRouteKey(method, pattern)]
	return taken && holder == "module "+r.module.Name()
}

// declaredPublic reports whether the module declares fullMethod public
// through apimodule.GRPCPublicMethodLister.
func (r *moduleRouteRegistrar) declaredPublic(fullMethod string) bool {
	lister, ok := r.module.(apimodule.GRPCPublicMethodLister)
	return ok && slices.Contains(lister.PublicGRPCMethods(), fullMethod)
}

// lookupModuleMethodDescriptor finds the method descriptor of a full gRPC
// method name ("/package.Service/Method") in the global protobuf registry,
// where every generated file registers itself at init.
func lookupModuleMethodDescriptor(fullMethod string) (protoreflect.MethodDescriptor, error) {
	name := protoreflect.FullName(strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", "."))
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	if err != nil {
		return nil, fmt.Errorf("method descriptor %s: %w", name, err)
	}
	method, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		return nil, fmt.Errorf("descriptor %s is not a method", name)
	}
	return method, nil
}

// moduleRPCRouteHandler serves one derived route: the request message the
// generated handler allocates is transcoded from the path variables, query
// parameters and body as the binding says, the handler runs with no
// interceptor (the REST middleware already authorized the call against the
// method's permission, with the caller's identity on the request context),
// and the response message is answered as protojson. A request that does
// not fit the rule is a 400 and never reaches the method's logic; a handler
// error answers the status of its class.
func (s *Server) moduleRPCRouteHandler(b moduleRESTBinding, impl any, md grpc.MethodDesc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBoundedBody(w, r, resolveMaxBodyBytes(s.maxBodyBytes))
		if !ok {
			return
		}
		query := r.URL.Query()
		dec := func(v any) error {
			msg, ok := v.(proto.Message)
			if !ok {
				return &ModuleMethodRequestTypeError{FullMethod: b.FullMethod}
			}
			return b.decodeRequest(msg, func(name string) string { return chi.URLParam(r, name) }, query, body)
		}
		out, err := md.Handler(impl, r.Context(), dec, nil)
		if err != nil {
			// A request that does not fit its rule is classed InvalidArgument
			// (400); anything else is the method's own refusal, classed by
			// its gRPC status or its cause.
			var reqErr *ModuleRESTRequestError
			if !errors.As(err, &reqErr) {
				err = &ModuleMethodCallError{FullMethod: b.FullMethod, Err: err}
			}
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		msg, ok := out.(proto.Message)
		if !ok {
			writeErrorJSON(w, http.StatusInternalServerError, &ModuleMethodResponseTypeError{FullMethod: b.FullMethod})
			return
		}
		payload, err := b.encodeResponse(msg)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(payload); err != nil {
			slog.Debug("rest: write module method response", "method", b.FullMethod, "error", err)
		}
	}
}
