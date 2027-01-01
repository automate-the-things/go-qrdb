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

// REST routes derived from a module's gRPC registration (SPEC row
// module-rest-derivation, #2355). A module is reached over REST through its
// RegisterGRPC registration: every unary method gets the routes
// deriveModuleRESTBindings derives from its google.api.http annotation, or
// its default route, registered through the same permission-recording
// helpers the module's own routes would use, under the method's
// (qrdb.v1.permission) proto option, except a binding the module's own
// RegisterHTTP route takes precedence over.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/jeremyhahn/go-qrdb/internal/publicpath"
	"github.com/jeremyhahn/go-qrdb/internal/restroutemethod"
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
)

// moduleServiceCapture is the grpc.ServiceRegistrar the REST server hands a
// module's RegisterGRPC: it records each service and its implementation.
type moduleServiceCapture struct {
	services []moduleCapturedService
}

type moduleCapturedService struct {
	desc *grpc.ServiceDesc
	impl any
}

// RegisterService implements grpc.ServiceRegistrar.
func (c *moduleServiceCapture) RegisterService(desc *grpc.ServiceDesc, impl any) {
	c.services = append(c.services, moduleCapturedService{desc: desc, impl: impl})
}

// registerModuleRPCRoutes registers the derived REST routes of every unary
// method m registers through RegisterGRPC. routeFn is the permission-
// recording helper the module's own Handle routes go through (with the
// module's auth fallback attached). A method the module declares public
// (apimodule.GRPCPublicMethodLister) is registered public, as on gRPC and
// QUIC. A method with neither a (qrdb.v1.permission) option nor a public
// declaration fails construction with *ModuleMethodDescriptorError: REST
// cannot authorize it, and a missing endpoint must not wait to be found as a
// 404. A binding whose HTTP method and pattern the module registered itself
// (own) is left to that route; the method's other bindings, and every other
// method, are still derived. Each route carries its method's full name, so
// admission charges the rate-limit rule that names the method (#2357).
// A service whose descriptor is not in the protobuf registry, or a rule
// that cannot be served, fails construction with *ModuleHTTPRuleError, and
// so, once the built-ins have registered, does a route that overlaps a
// built-in or exempt path (assertNoDerivedRouteOverlaps).
func (s *Server) registerModuleRPCRoutes(m apimodule.ServiceModule, routeFn func(method, pattern string, perm permission.Permission, h http.HandlerFunc), own *moduleOwnRoutes) {
	capture := &moduleServiceCapture{}
	m.RegisterGRPC(capture)
	var public []string
	if lister, ok := m.(apimodule.GRPCPublicMethodLister); ok {
		public = lister.PublicGRPCMethods()
	}
	for _, svc := range capture.services {
		desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc.desc.ServiceName))
		sd, ok := desc.(protoreflect.ServiceDescriptor)
		if err != nil || !ok {
			panic(&ModuleHTTPRuleError{FullMethod: "/" + svc.desc.ServiceName,
				Reason: "the service's descriptor is not in the protobuf registry, so no REST route can be derived"})
		}
		for _, gm := range svc.desc.Methods {
			fullMethod := "/" + svc.desc.ServiceName + "/" + gm.MethodName
			md := sd.Methods().ByName(protoreflect.Name(gm.MethodName))
			if md == nil {
				panic(&ModuleHTTPRuleError{FullMethod: fullMethod, Reason: "the method is not in its service's descriptor"})
			}
			bindings, err := deriveModuleRESTBindings(md)
			if err != nil {
				panic(err)
			}
			isPublic := slices.Contains(public, fullMethod)
			perm, found := authmw.LookupGRPCFromDescriptor(fullMethod)
			if !isPublic && !found {
				panic(&ModuleMethodDescriptorError{Module: m.Name(), FullMethod: fullMethod,
					Reason: "the method has no (qrdb.v1.permission) option and is not in PublicGRPCMethods(), so its REST route cannot be authorized"})
			}
			for _, b := range bindings {
				if own.holds(b.HTTPMethod, b.Pattern) {
					// The module's own route serves this binding of the
					// method, so a rule on the method covers it too.
					restroutemethod.Set(s.routePerms, b.HTTPMethod, b.Pattern, fullMethod, perm)
					continue
				}
				s.derivedRoutes = append(s.derivedRoutes, derivedModuleRoute{module: m.Name(), binding: b})
				h := moduleRPCHandler(b, svc.impl, gm)
				if isPublic {
					s.public(b.HTTPMethod, b.Pattern, h)
				} else {
					routeFn(b.HTTPMethod, b.Pattern, perm, h)
				}
				restroutemethod.Set(s.routePerms, b.HTTPMethod, b.Pattern, fullMethod, perm)
			}
		}
	}
}

// moduleOwnRoutes is the set of routes a module registered itself through
// RegisterHTTP (Handle, HandlePublic, HandleOptional and its direct
// routes), keyed by authmw.RESTRouteKey: HTTP method and pattern with
// path-variable names dropped and regexp constraints kept, the identity chi
// routes by. A derived binding on a route in the set is not registered: the
// module's own route takes precedence over that binding, and over no other.
// An own /v1/x/{id:[0-9]+} is not /v1/x/{id}, so it leaves the derived
// unconstrained route in place; an own /v1/x/{id}:cancel is /v1/x/{p0}:cancel.
type moduleOwnRoutes struct {
	keys map[string]struct{}
}

func (o *moduleOwnRoutes) add(method, pattern string) {
	if o.keys == nil {
		o.keys = make(map[string]struct{})
	}
	o.keys[authmw.RESTRouteKey(canonicalRouteMethod(method), pattern)] = struct{}{}
}

// canonicalRouteMethod is method as chi routes and walks it: upper case,
// with apimodule.AnyMethod kept as is. A registrar records the spelling a
// module passed; chi upper-cases it, so every key, collision check and
// coverage check compares this one spelling.
func canonicalRouteMethod(method string) string {
	if method == apimodule.AnyMethod {
		return method
	}
	return strings.ToUpper(method)
}

// holds reports whether the module registered method and pattern itself,
// on that method or on every method (apimodule.AnyMethod).
func (o *moduleOwnRoutes) holds(method, pattern string) bool {
	if o == nil {
		return false
	}
	_, onMethod := o.keys[authmw.RESTRouteKey(canonicalRouteMethod(method), pattern)]
	_, onAny := o.keys[authmw.RESTRouteKey(apimodule.AnyMethod, pattern)]
	return onMethod || onAny
}

// ModuleMethodDescriptorError is the construction-time refusal of a module
// unary method the REST server cannot serve: it carries no
// (qrdb.v1.permission) option and the module does not declare it public, so
// its derived route could be neither authorized nor exempted. NewServer
// panics with it, as the MCP and QUIC servers refuse the same method.
type ModuleMethodDescriptorError struct {
	Module     string
	FullMethod string
	Reason     string
}

func (e *ModuleMethodDescriptorError) Error() string {
	return fmt.Sprintf("rest: module %q method %s: %s", e.Module, e.FullMethod, e.Reason)
}

// derivedModuleRoute is one REST route registerModuleRPCRoutes derived, and
// the module it was derived for.
type derivedModuleRoute struct {
	module  string
	binding moduleRESTBinding
}

// reservedRoutePath is a path pattern no derived module route may overlap,
// and what it is, for the construction error.
type reservedRoutePath struct {
	pattern string
	what    string
}

// assertNoDerivedRouteOverlaps refuses, with *ModuleHTTPRuleError, a derived
// module route whose pattern can match a request path that something other
// than the route's own registration authenticates or authorizes
// (go-qrdb#2477):
//
//   - a pre-authentication path (publicpath): RESTMiddleware exempts it from
//     authentication on every method before it looks the route up, so a
//     module method on another verb of it would run anonymously;
//   - a sealed-window or awaiting-admin-credential allowlist entry: those
//     gates dispatch an allowlisted request straight to the router;
//   - the path of any built-in route, enabled or not: routeIf and publicIf
//     record a disabled built-in in the permission matcher but not in the
//     router, so where a derived template overlaps it the matcher would
//     authorize a request by the built-in's declaration (public, for a
//     disabled invitation redemption) while the router serves the module.
//
// Every list is checked on every method, and the overlap is decided by
// routePatternsOverlap. The built-ins register after the modules, so this
// runs once construction has registered them all.
func (s *Server) assertNoDerivedRouteOverlaps() {
	if len(s.derivedRoutes) == 0 {
		return
	}
	var reserved []reservedRoutePath
	for _, p := range publicpath.Paths() {
		reserved = append(reserved, reservedRoutePath{pattern: p, what: "the pre-authentication path " + p})
	}
	for _, e := range SealedWindowAllowlist {
		reserved = append(reserved, reservedRoutePath{pattern: allowlistEntryPattern(e), what: fmt.Sprintf("the sealed-window allowlist entry %q", e)})
	}
	for _, e := range AwaitingAdminCredentialAllowlist {
		reserved = append(reserved, reservedRoutePath{pattern: allowlistEntryPattern(e), what: fmt.Sprintf("the awaiting-admin-credential allowlist entry %q", e)})
	}
	builtins := make([]string, 0, len(s.routeOwners))
	for key, owner := range s.routeOwners {
		if owner == builtinRouteOwner {
			builtins = append(builtins, key)
		}
	}
	sort.Strings(builtins)
	for _, key := range builtins {
		_, pattern, _ := strings.Cut(key, " ")
		reserved = append(reserved, reservedRoutePath{pattern: pattern, what: "the built-in route " + key})
	}
	for _, d := range s.derivedRoutes {
		var overlaps []string
		for _, r := range reserved {
			if routePatternsOverlap(d.binding.Pattern, r.pattern) {
				overlaps = append(overlaps, r.what)
			}
		}
		if len(overlaps) > 0 {
			panic(&ModuleHTTPRuleError{
				FullMethod: d.binding.FullMethod,
				Template:   d.binding.Template,
				Reason: fmt.Sprintf("module %s's route %s %s overlaps %s; a path that matches both could take its authentication exemption or authorization",
					d.module, d.binding.HTTPMethod, d.binding.Pattern, strings.Join(overlaps, ", ")),
			})
		}
	}
}

// allowlistEntryPattern is the path pattern of a sealedwindow REST allowlist
// entry: its method qualifier, if any, is dropped (the overlap check covers
// every method), and a prefix entry ("/a/") becomes a catch-all ("/a/*").
func allowlistEntryPattern(entry string) string {
	if _, path, qualified := strings.Cut(entry, " "); qualified {
		entry = path
	}
	if strings.HasSuffix(entry, "/") {
		return entry + "*"
	}
	return entry
}

// routeSegmentKind classifies one segment of a route pattern.
type routeSegmentKind int

const (
	// routeSegmentLiteral matches exactly its text.
	routeSegmentLiteral routeSegmentKind = iota
	// routeSegmentVariable ({name}, {name:regexp}, {p0}:verb) matches any
	// single segment.
	routeSegmentVariable
	// routeSegmentRest (*, **, or a segment with a trailing *) matches the
	// remainder of the path, any number of segments.
	routeSegmentRest
)

type routeSegment struct {
	kind    routeSegmentKind
	literal string
	// prefix and suffix are the literal text a variable segment requires
	// before its first and after its last variable, as in "{id}:cancel".
	prefix, suffix string
}

// routePatternsOverlap reports whether a single concrete request path can
// match both route patterns a and b. The patterns are compared segment by
// segment: a variable segment matches any single segment and a rest segment
// matches the remainder, so "/v1/{a}/x" overlaps "/v1/invitations/x" and
// "/v1/{a}/x" overlaps "/v1/b/{c}". The answer errs towards overlap: a
// segment that mixes text and a variable counts as a variable.
func routePatternsOverlap(a, b string) bool {
	as, bs := routePatternSegments(a), routePatternSegments(b)
	for len(as) > 0 && len(bs) > 0 {
		if as[0].kind == routeSegmentRest || bs[0].kind == routeSegmentRest {
			return true
		}
		if !routeSegmentsOverlap(as[0], bs[0]) {
			return false
		}
		as, bs = as[1:], bs[1:]
	}
	if len(as) == len(bs) {
		return true
	}
	left := as
	if len(left) == 0 {
		left = bs
	}
	return left[0].kind == routeSegmentRest
}

// routeSegmentsOverlap reports whether one concrete path segment can match
// both segments a and b. A variable segment matches only a segment carrying
// its literal prefix and suffix, so "{id}:cancel" never matches "health".
func routeSegmentsOverlap(a, b routeSegment) bool {
	switch {
	case a.kind == routeSegmentLiteral && b.kind == routeSegmentLiteral:
		return a.literal == b.literal
	case a.kind == routeSegmentLiteral:
		a, b = b, a
		fallthrough
	case b.kind == routeSegmentLiteral:
		return len(b.literal) >= len(a.prefix)+len(a.suffix) &&
			strings.HasPrefix(b.literal, a.prefix) && strings.HasSuffix(b.literal, a.suffix)
	}
	return (strings.HasPrefix(a.prefix, b.prefix) || strings.HasPrefix(b.prefix, a.prefix)) &&
		(strings.HasSuffix(a.suffix, b.suffix) || strings.HasSuffix(b.suffix, a.suffix))
}

// routePatternSegments splits a route pattern into its segments, without
// splitting inside a {variable} (whose regexp may contain a slash).
func routePatternSegments(pattern string) []routeSegment {
	pattern = strings.TrimPrefix(pattern, "/")
	var parts []string
	depth, start := 0, 0
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '{':
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		case '/':
			if depth == 0 {
				parts = append(parts, pattern[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, pattern[start:])
	segs := make([]routeSegment, 0, len(parts))
	for _, p := range parts {
		i, j := strings.IndexByte(p, '{'), strings.LastIndexByte(p, '}')
		switch {
		case strings.HasSuffix(p, "*"):
			segs = append(segs, routeSegment{kind: routeSegmentRest})
		case i >= 0 && j > i:
			segs = append(segs, routeSegment{kind: routeSegmentVariable,
				prefix: p[:i], suffix: p[j+1:]})
		default:
			segs = append(segs, routeSegment{kind: routeSegmentLiteral, literal: p})
		}
	}
	return segs
}

// moduleRPCHandler serves one derived route: it transcodes the request into
// the method's request message, calls the module's implementation (the
// REST middleware has already authenticated and authorized the request, so
// no interceptor runs) and writes the response, or its response_body field,
// as JSON. A request that does not fit the rule never reaches the
// implementation; it, and an error the implementation returns, are answered
// with the status mapHTTPError gives the error's class.
func moduleRPCHandler(b moduleRESTBinding, impl any, gm grpc.MethodDesc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var reqErr error
		dec := func(v any) error {
			msg, ok := v.(proto.Message)
			if !ok {
				reqErr = &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "message",
					Err: fmt.Errorf("request type %T is not a protobuf message", v)}
				return reqErr
			}
			reqErr = b.readRequest(r, msg)
			return reqErr
		}
		out, err := gm.Handler(impl, r.Context(), dec, nil)
		if reqErr != nil {
			// The request error declares its class (TooLarge for a body over
			// the bound, InvalidArgument otherwise), so the mapper answers
			// 413 or 400.
			writeErrorJSON(w, mapHTTPError(reqErr), reqErr)
			return
		}
		if err != nil {
			writeModuleRPCError(w, err)
			return
		}
		msg, ok := out.(proto.Message)
		if !ok {
			writeErrorJSON(w, http.StatusInternalServerError, fmt.Errorf("module method %s: response type %T is not a protobuf message", b.FullMethod, out))
			return
		}
		body, err := b.encodeResponse(msg)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(body); err != nil {
			slog.Debug("rest: write module response", "method", b.FullMethod, "error", err)
		}
	}
}

// ErrorClass reports a request that does not fit the method's rule: a body
// over the server's byte bound is TooLarge (the caller can send less), any
// other part that cannot be read or decoded is InvalidArgument.
func (e *ModuleRESTRequestError) ErrorClass() errclass.Class {
	var tooLarge *http.MaxBytesError
	if errors.As(e.Err, &tooLarge) {
		return errclass.TooLarge
	}
	return errclass.InvalidArgument
}

// moduleClassByGRPCCode reads a module's gRPC status code as the class of
// failure it names, so a status-only error renders through the same
// class-to-status table as every other REST answer (OutOfRange is 416,
// FailedPrecondition 409). Unknown, and any code not listed, is
// Unclassified.
var moduleClassByGRPCCode = map[codes.Code]errclass.Class{
	codes.Canceled:           errclass.Canceled,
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

// writeModuleRPCError answers a module method's error. A recognised qrdb
// class takes precedence, as on MCP and QUIC, so a wrapped error carrying
// both a class and a gRPC status keeps its class, refusal and retry delay.
// Only an otherwise unclassified error falls back to its gRPC status: its
// code picks the class, its message is the error text, a
// google.rpc.ErrorInfo detail is the refusal's code and metadata, and a
// google.rpc.RetryInfo detail is the Retry-After header.
func writeModuleRPCError(w http.ResponseWriter, err error) {
	if errclass.Classify(err) != errclass.Unclassified {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	st, ok := status.FromError(err)
	if !ok {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	class, known := moduleClassByGRPCCode[st.Code()]
	if !known {
		class = errclass.Unclassified
	}
	body := errorResponse{Error: st.Message()}
	qrdbReason := false
	for _, d := range st.Details() {
		switch d := d.(type) {
		case *errdetails.ErrorInfo:
			// An ErrorInfo without a domain names no one's reason; one
			// from another domain keeps its domain, so its reason is
			// never read as qrdb's (refusalCatcher, as the gRPC
			// forwarder checks the domain). qrdb's own ErrorInfo is the
			// refusal wherever it stands among the details; the first
			// foreign one is the fallback when qrdb's is absent.
			switch {
			case qrdbReason || d.GetDomain() == "":
			case d.GetDomain() == replicaforward.ErrorDomain:
				body.Code, body.Metadata, body.Domain = d.GetReason(), d.GetMetadata(), ""
				qrdbReason = true
			case body.Code == "":
				body.Code, body.Metadata, body.Domain = d.GetReason(), d.GetMetadata(), d.GetDomain()
			}
		case *errdetails.RetryInfo:
			if delay := d.GetRetryDelay(); delay != nil && delay.IsValid() {
				w.Header().Set("Retry-After", strconv.FormatInt(authmw.RetryAfterSeconds(delay.AsDuration()), 10))
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatusByClass[class])
	if encErr := json.NewEncoder(w).Encode(body); encErr != nil {
		slog.Error("rest: JSON encode error", "error", encErr)
	}
}
