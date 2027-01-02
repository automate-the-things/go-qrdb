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

package quic

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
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
// one module's ServiceModule.RegisterGRPC and then RegisterQUIC. It projects
// every unary and server-streaming method the module registers onto the
// native QUIC frame protocol: see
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
// A server-streaming method (a desc.Streams entry with ServerStreams and not
// ClientStreams) is projected onto the stream path (projectGRPCServerStream):
// its frame key, permission and public carve-out are resolved exactly as for
// a unary method, and each message it sends reaches the client as one
// StatusOK frame on the request's stream, in send order. A client-streaming
// or bidirectional method is NOT projected -- the frame protocol carries one
// request per stream -- so it stays unreachable over QUIC. That is logged,
// not fatal: the module's other methods still deserve to be reachable.
func (r *moduleGRPCRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	serviceKey := "/" + desc.ServiceName
	_, serviceDerived := r.derived[serviceKey]
	if !r.fromQUICHook {
		r.derived[serviceKey] = struct{}{}
	}
	var skipped []string
	for _, sd := range desc.Streams {
		fullMethod := "/" + desc.ServiceName + "/" + sd.StreamName
		if !ProjectsStream(sd) {
			skipped = append(skipped, fullMethod)
			continue
		}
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
		h := r.s.projectGRPCServerStream(fullMethod, impl, sd)
		perm := descriptorPermission(fullMethod)
		_, soGated := authmw.SOPermissions[perm]
		// The same public carve-out, SO exception and SO PIN carrier as a
		// unary method below: the stream path runs the same SO gate.
		if r.declaredPublic(fullMethod) {
			if soGated {
				panic(fmt.Sprintf("quic: module %s declares %s public, but its (qrdb.v1.permission) option %s requires Security Officer authorization",
					r.module.Name(), fullMethod, perm))
			}
			r.s.methodPerms.RegisterPublic(fullMethod)
		} else {
			if soGated {
				r.registerSOPINCarrier(fullMethod, perm)
			}
			r.s.handleStreamOnly(fullMethod, perm)
		}
		r.s.streamHandlers[fullMethod] = h
	}
	if len(skipped) > 0 && (!r.fromQUICHook || !serviceDerived) {
		slog.Warn("quic: module client-streaming and bidirectional methods are not projected onto the native QUIC frame protocol",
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
		perm := descriptorPermission(fullMethod)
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

// ProjectsStream reports whether QUIC serves the module stream sd: a
// server-streaming method (ServerStreams and not ClientStreams) is projected
// onto the request's stream; a client-streaming or bidirectional one is not,
// and stays unreachable over QUIC. The node's start-time check of method
// rate-limit rules reads the same answer (#2612).
func ProjectsStream(sd grpc.StreamDesc) bool {
	return sd.ServerStreams && !sd.ClientStreams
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
	md := methodDescriptor(fullMethod)
	if md == nil {
		return nil
	}
	return md.Input()
}

// methodDescriptor resolves the method descriptor of a full gRPC method name
// through the global proto registry as it stands now. Nil means the method
// is not registered there.
func methodDescriptor(fullMethod string) protoreflect.MethodDescriptor {
	name := strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", ".")
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return nil
	}
	md, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		return nil
	}
	return md
}

// descriptorPermission reads a derived method's (qrdb.v1.permission) option
// from its descriptor as the proto registry holds it at construction, empty
// when the method or the option is absent. It does not go through
// authmw.LookupGRPCFromDescriptor: that cache keeps a miss for the life of
// the process, so a lookup made before a module registered its protobuf
// file would hide the option from the QUIC registrar after the descriptor
// exists, and an SO-gated method could be admitted public with no SO gate
// (#2528). The proto option alone governs admission (docs/SPEC.md,
// module-single-descriptor).
func descriptorPermission(fullMethod string) permission.Permission {
	md := methodDescriptor(fullMethod)
	if md == nil {
		return ""
	}
	opts, ok := md.Options().(*descriptorpb.MethodOptions)
	if !ok || opts == nil || !proto.HasExtension(opts, qrdbv1.E_Permission) {
		return ""
	}
	value, _ := proto.GetExtension(opts, qrdbv1.E_Permission).(string)
	return permission.Permission(value)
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

// projectGRPCServerStream adapts one server-streaming grpc.StreamDesc into a
// streamMethodHandler. The generated Handler reads the one request message
// from the frame payload (moduleServerStream.RecvMsg) and calls the module's
// own implementation, which sends its messages through
// moduleServerStream.SendMsg: each becomes one StatusOK frame tagged with
// requestID on the request's stream, written in send order on a stream QUIC
// delivers in order, so the client reads them in exactly the order the
// method sent them. As for a unary method, the dispatch loop has already
// authenticated and authorized the frame, so no interceptor runs.
//
// The call ends when the method returns: with no error the stream is closed
// (its FIN tells the client the last message has arrived), and with an
// error one error frame is written in its place, mapped like a unary
// method's error. Either way the server waits for the client's
// acknowledgement, as a unary reply does, so Stop cannot discard the tail.
// The method's context is cancelled when the client closes or resets the
// stream and when Stop begins, and a message write blocked on flow control
// is woken then too, so an open stream never holds Stop's drain.
// A method that panics ends the call as one that returned an internal error
// (runModuleStreamMethod).
// The returned status is the one the call ended with, for the request log.
func (s *Server) projectGRPCServerStream(fullMethod string, impl any, sd grpc.StreamDesc) streamMethodHandler {
	return func(ctx context.Context, stream servedStream, requestID uint64, payload []byte) uint16 {
		// A service principal's call ends once the principal is disabled.
		held := s.authMW.HoldStream(ctx)
		defer held.Close()
		callCtx, cancel := context.WithCancel(held.Context(ctx))
		defer cancel()
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-stream.Context().Done():
			case <-s.stopping:
			case <-callCtx.Done():
				// The method returned, unless a refusal ended the call: a
				// blocked send is woken for that as for a hang-up.
				if held.Refused() == nil {
					return
				}
			}
			cancel()
			// A send already blocked on flow control -- a client that keeps
			// the connection open but stopped reading -- does not watch the
			// context. An expired write deadline wakes it, so Stop is not
			// held for its whole grace period.
			_ = stream.SetWriteDeadline(time.Now())
		}()

		ss := &moduleServerStream{
			ctx:       callCtx,
			method:    fullMethod,
			stream:    stream,
			requestID: requestID,
			payload:   payload,
			held:      held,
		}
		panicked, err := runModuleStreamMethod(fullMethod, sd.Handler, impl, ss)
		refused := held.Refused()
		if refused != nil {
			err = refused
		}
		// Settle the watcher before the call's end is written, so the
		// deadline it may set cannot land on the terminal frame; that frame
		// gets its own bound instead (endModuleStreamWithError), for a client
		// that is not reading.
		cancel()
		<-watchDone
		if ss.writeFailed() {
			// A message frame failed part-way: the stream may hold a torn
			// frame, so nothing written after it -- an error frame or a FIN
			// -- can tell the client how the call ended. Reset instead.
			abortModuleStream(stream)
			if panicked || err == nil {
				return wire.StatusError
			}
			st, _ := mapServiceError(err)
			return st
		}
		if panicked || err != nil {
			// A panic ends the call like a returned error, through the same
			// bounded error-or-reset path, answering the internal error the
			// server answers any recovered handler panic with.
			st, body := errorFrameBody(wire.StatusError, wire.ErrorPayload{Message: internalErrorMessage})
			if refused != nil {
				st, body = errorFrame(authnStatus(refused), refused)
			} else if !panicked {
				st, body = mapServiceError(err)
			}
			if wErr := endModuleStreamWithError(stream, requestID, st, body); wErr != nil {
				slog.Debug("quic: module stream error frame not delivered",
					"method", fullMethod, "error", err, "write_error", wErr)
			}
			return st
		}
		_ = stream.Close()
		awaitStreamAck(stream, quicStreamEndAckTimeout)
		return wire.StatusOK
	}
}

// runModuleStreamMethod runs a projected server-streaming method and
// recovers a panic in it, reporting panicked instead. The panic is
// recovered here, where the call's stream state is still at hand, rather
// than by handleStream's outer recovery: that one answers with a single
// unbounded write after the call's watcher may already have expired the
// stream's write deadline, and its failure would leave the deferred Close
// to send a clean FIN after the OK frames already sent.
func runModuleStreamMethod(fullMethod string, h grpc.StreamHandler, impl any, ss grpc.ServerStream) (panicked bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("quic: module stream method panic recovered",
				"method", fullMethod,
				"panic", r,
				"stack", string(debug.Stack()),
			)
			panicked, err = true, nil
		}
	}()
	return false, h(impl, ss)
}

// moduleStreamAbortCode is the application error code a module stream's
// write side is reset with when the call's end cannot be delivered as a
// frame. A reset, unlike a FIN, never reads as "every message arrived".
const moduleStreamAbortCode = 1

// moduleStreamEndWriteTimeout bounds the write of a module stream's terminal
// error frame: a client that stopped reading must not hold the call, and
// with it Stop's drain, while flow control blocks the frame.
const moduleStreamEndWriteTimeout = time.Second

// moduleStreamErrorTooLargeMessage replaces an error whose frame would exceed
// wire.MaxPayloadSize, so the call still ends with an error frame.
const moduleStreamErrorTooLargeMessage = "error message too large for a frame"

// errModuleStreamBroken refuses a send after an earlier frame write failed.
var errModuleStreamBroken = errors.New("an earlier message frame was not written")

// abortModuleStream resets both halves of a module stream whose end cannot be
// delivered as a frame. The write side is reset so a client never reads a
// clean FIN as "every message arrived"; the read side is cancelled too,
// since no acknowledgement will be read on it: left open, a client that
// keeps its request side open would hold the stream -- one of the
// connection's limited stream slots -- after the call has ended.
func abortModuleStream(stream servedStream) {
	stream.CancelWrite(moduleStreamAbortCode)
	stream.CancelRead(moduleStreamAbortCode)
}

// endModuleStreamWithError ends a module stream with the error frame
// (st, body) and waits for the client's acknowledgement, as writeResponse
// does. A body too large for a frame is replaced by a bounded one carrying
// the same status. The frame's write is bounded by
// moduleStreamEndWriteTimeout, from the moment the body is ready. If the
// frame still cannot be written the stream is aborted (abortModuleStream):
// the deferred Close in handleStream would otherwise send a clean FIN, and
// a client that already read OK frames would take the partial result as
// complete.
func endModuleStreamWithError(stream servedStream, requestID uint64, st uint16, body []byte) error {
	if len(body) > wire.MaxPayloadSize {
		st, body = errorFrameBody(st, wire.ErrorPayload{Message: moduleStreamErrorTooLargeMessage})
	}
	// The bound starts only now, with the final body in hand: classifying
	// and encoding the error -- an oversized one is serialised in full
	// before it is replaced -- must not spend the time the frame has to
	// reach a client that is draining the stream.
	_ = stream.SetWriteDeadline(time.Now().Add(moduleStreamEndWriteTimeout))
	if err := wire.WriteResponse(stream, requestID, st, body); err != nil {
		abortModuleStream(stream)
		return err
	}
	_ = stream.Close()
	awaitStreamAck(stream, quicStreamEndAckTimeout)
	return nil
}

// moduleServerStream is the grpc.ServerStream a projected server-streaming
// method runs on. It carries exactly one request message, the frame payload,
// and writes each sent message as a StatusOK frame on the QUIC stream.
// Headers and trailers have no frame on the native protocol and are dropped.
type moduleServerStream struct {
	ctx       context.Context
	method    string
	stream    servedStream
	requestID uint64
	payload   []byte

	// mu serialises RecvMsg and frame writes: a method that sends from more
	// than one goroutine must not interleave two frames on the stream.
	mu       sync.Mutex
	received bool
	// failed records that a message frame write failed, possibly after
	// part of the frame reached the stream.
	failed bool

	// held admits each message of a service principal's call.
	held *authmw.HeldStream
}

// writeFailed reports whether a message frame write failed.
func (m *moduleServerStream) writeFailed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.failed
}

// Context returns the call's context: the request's authenticated context,
// cancelled when the client goes away or the server stops.
func (m *moduleServerStream) Context() context.Context { return m.ctx }

// SetHeader is accepted and dropped: the frame protocol has no headers.
func (m *moduleServerStream) SetHeader(metadata.MD) error { return nil }

// SendHeader is accepted and dropped: the frame protocol has no headers.
func (m *moduleServerStream) SendHeader(metadata.MD) error { return nil }

// SetTrailer is dropped: the frame protocol has no trailers.
func (m *moduleServerStream) SetTrailer(metadata.MD) {}

// RecvMsg decodes the frame payload into v on the first call and reports
// io.EOF on every later one: a server-streaming call has one request.
func (m *moduleServerStream) RecvMsg(v any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.received {
		return io.EOF
	}
	m.received = true
	msg, ok := v.(proto.Message)
	if !ok {
		return &ModuleMethodRequestTypeError{Method: m.method}
	}
	if err := proto.Unmarshal(m.payload, msg); err != nil {
		return &UnmarshalError{Err: err}
	}
	return nil
}

// SendMsg writes v as the next StatusOK frame of the call. It refuses once
// the call's context is done -- the client is gone or the server stopping --
// so a method that keeps sending learns to stop. A write already blocked on
// flow control when that happens is woken by the stream's write deadline
// (see projectGRPCServerStream) and fails; after a failed write every later
// send is refused, since the stream may hold a torn frame.
func (m *moduleServerStream) SendMsg(v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return &ModuleMethodResponseTypeError{Method: m.method}
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return &MarshalError{Err: err}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.ctx.Err(); err != nil {
		return fmt.Errorf("quic: send %s message: %w", m.method, err)
	}
	if m.failed {
		return fmt.Errorf("quic: send %s message: %w", m.method, errModuleStreamBroken)
	}
	if err := m.held.Admit(); err != nil {
		return err
	}
	if err := wire.WriteResponse(m.stream, m.requestID, wire.StatusOK, data); err != nil {
		// Only a failed stream write can leave a torn frame; a message
		// refused as too large wrote nothing, and the call can still end
		// with an error frame.
		var we *wire.WriteError
		if errors.As(err, &we) {
			m.failed = true
		}
		return fmt.Errorf("quic: send %s message: %w", m.method, err)
	}
	return nil
}
