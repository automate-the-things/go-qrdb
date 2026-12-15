package rest

// REST routes derived from a module's gRPC registration (SPEC row
// module-rest-derivation, #2355). A module that registers no REST route of
// its own through RegisterHTTP is reached over REST through its
// RegisterGRPC registration: every unary method gets the routes
// deriveModuleRESTBindings derives from its google.api.http annotation, or
// its default route, registered through the same permission-recording
// helpers the module's own routes would use, under the method's
// (qrdb.v1.permission) proto option.

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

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
// declaration gets no route: REST cannot authorize it, and gRPC denies it.
// A service whose descriptor is not in the protobuf registry, or a rule
// that cannot be served, fails construction with *ModuleHTTPRuleError.
func (s *Server) registerModuleRPCRoutes(m apimodule.ServiceModule, routeFn func(method, pattern string, perm permission.Permission, h http.HandlerFunc)) {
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
				slog.Warn("rest: module method has no (qrdb.v1.permission) option and is not public; no REST route derived",
					"module", m.Name(), "method", fullMethod)
				continue
			}
			for _, b := range bindings {
				h := moduleRPCHandler(b, svc.impl, gm)
				if isPublic {
					s.public(b.HTTPMethod, b.Pattern, h)
					continue
				}
				routeFn(b.HTTPMethod, b.Pattern, perm, h)
			}
		}
	}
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
			if st, ok := status.FromError(err); ok {
				writeErrorJSON(w, moduleRPCHTTPStatus(st.Code()), errors.New(st.Message()))
				return
			}
			writeErrorJSON(w, mapHTTPError(err), err)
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

// moduleRPCHTTPStatus maps a gRPC status code to the HTTP status a REST
// caller gets, as google.api.http transcoding maps them.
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

func moduleRPCHTTPStatus(c codes.Code) int {
	switch c {
	case codes.OK:
		return http.StatusOK
	case codes.Canceled:
		return 499
	case codes.InvalidArgument, codes.OutOfRange, codes.FailedPrecondition:
		return http.StatusBadRequest
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		return http.StatusConflict
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}
