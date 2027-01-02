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

package embedded

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	// moduleCallSource is the Source of an in-process call: every public call
	// made in the process draws on one rate-limit bucket.
	moduleCallSource = "in-process"

	// moduleDatabaseKey is the metadata key that selects the database, the one
	// the gRPC transport reads (pkg/api/grpc.MetadataDatabase).
	moduleDatabaseKey = "x-qrdb-database"

	// healthServicePrefix is the gRPC health service, which every gRPC
	// listener serves without credentials.
	healthServicePrefix = "/grpc.health.v1.Health/"

	// moduleCloseWait bounds how long ModuleConn.Close waits for the handlers
	// it cancelled.
	moduleCloseWait = 5 * time.Second
)

// ModuleConn is an in-process grpc.ClientConnInterface over the services a
// node's modules register through RegisterGRPC: a generated client built on
// it calls the module without a network connection and without any embedded
// code of the module's own.
//
// The caller is the identity its context carries (auth.WithIdentity), as for
// every other call of the embedded transport. Each call passes the
// transport's gates and then AuthMiddleware.Admit under the permission the
// method's (qrdb.v1.permission) option declares, so it is refused with the
// status a gRPC listener answers. A refusal also unwraps to its typed error
// (errors.As).
//
// Requests and responses are copied, so neither side sees the other's later
// changes. The caller's outgoing metadata is the handler's incoming metadata,
// and its x-qrdb-database key selects the database: a call to a sealed tenant
// or database is refused.
//
// A seal ends the open streams. It does not cancel a unary call that was
// already admitted: the call runs until its handler returns, its caller's
// context ends, or Close cancels it.
//
// Of the call options, grpc.Header, grpc.Trailer and grpc.Peer are honoured,
// grpc.PerRPCCredentials is refused, and the rest, which tune a network
// connection, are ignored.
//
// A unary handler runs on the caller's goroutine. A stream's handler runs on
// its own until the stream ends: as over gRPC, a caller that does not read a
// stream to its end must cancel the context it opened it with.
type ModuleConn struct {
	t            *Transport
	methods      map[string]*moduleMethod
	services     map[string]struct{}
	soDualFactor bool

	mu     sync.Mutex
	closed bool
	nextID uint64
	// live holds the function that ends each call in progress.
	live map[uint64]func(error)
	wg   sync.WaitGroup
}

var _ grpc.ClientConnInterface = (*ModuleConn)(nil)

// moduleMethod is one method of a module: unary or stream is set.
type moduleMethod struct {
	name       string
	impl       any
	unary      *grpc.MethodDesc
	stream     *grpc.StreamDesc
	permission permission.Permission
	public     bool
	soGated    bool
}

// grpcModule is the part of apimodule.ServiceModule the connection uses. The
// package does not import apimodule, whose HTTP and MCP hooks would compile
// chi and mcp-go into every program that embeds a node.
type grpcModule interface {
	Name() string
	RegisterGRPC(reg grpc.ServiceRegistrar)
}

// publicMethodLister is the method of apimodule.GRPCPublicMethodLister.
type publicMethodLister interface {
	PublicGRPCMethods() []string
}

// NewModuleConn returns the in-process connection to the services modules
// register, each an apimodule.ServiceModule or any value with its Name and
// RegisterGRPC. It calls each module's RegisterGRPC once. The connection makes
// its calls through t: closing t refuses new ones.
//
// soDualFactor says the node demands the Security Officer PIN
// (auth.so_dual_factor) for the permissions in middleware.SOPermissions. An
// in-process call has no protected channel to carry the PIN, so a method
// under one of those permissions is then refused with
// *middleware.SOFactorError.
//
// It fails on declarations a network listener also refuses at start: a method
// registered twice (*DuplicateModuleMethodError), a malformed public method
// name (*middleware.InvalidPublicGRPCMethodError), and a public method whose
// permission needs the Security Officer (*PublicSOModuleMethodError).
func NewModuleConn[M grpcModule](t *Transport, modules []M, soDualFactor bool) (*ModuleConn, error) {
	c := &ModuleConn{
		t:            t,
		methods:      make(map[string]*moduleMethod),
		services:     make(map[string]struct{}),
		soDualFactor: soDualFactor,
		live:         make(map[uint64]func(error)),
	}
	for _, m := range modules {
		reg := &moduleCapture{conn: c, module: m.Name()}
		if lister, ok := any(m).(publicMethodLister); ok {
			reg.public = lister.PublicGRPCMethods()
		}
		for _, name := range reg.public {
			if !validModuleMethodName(name) {
				return nil, &authmw.InvalidPublicGRPCMethodError{Method: name}
			}
		}
		m.RegisterGRPC(reg)
		if reg.err != nil {
			return nil, reg.err
		}
	}
	return c, nil
}

// validModuleMethodName reports whether name is "/package.Service/Method".
func validModuleMethodName(name string) bool {
	rest, ok := strings.CutPrefix(name, "/")
	if !ok {
		return false
	}
	service, method, ok := strings.Cut(rest, "/")
	return ok && service != "" && method != "" && !strings.Contains(method, "/")
}

// moduleCapture is the grpc.ServiceRegistrar handed to one module's
// RegisterGRPC. It keeps the first error, because RegisterService has none to
// return.
type moduleCapture struct {
	conn   *ModuleConn
	module string
	public []string
	err    error
}

// RegisterService implements grpc.ServiceRegistrar.
func (r *moduleCapture) RegisterService(desc *grpc.ServiceDesc, impl any) {
	r.conn.services[desc.ServiceName] = struct{}{}
	for i := range desc.Methods {
		r.add(desc.ServiceName, desc.Methods[i].MethodName, &moduleMethod{impl: impl, unary: &desc.Methods[i]})
	}
	for i := range desc.Streams {
		r.add(desc.ServiceName, desc.Streams[i].StreamName, &moduleMethod{impl: impl, stream: &desc.Streams[i]})
	}
}

func (r *moduleCapture) add(service, method string, m *moduleMethod) {
	if r.err != nil {
		return
	}
	m.name = "/" + service + "/" + method
	if _, dup := r.conn.methods[m.name]; dup {
		r.err = &DuplicateModuleMethodError{Module: r.module, Method: m.name}
		return
	}
	m.permission = modulePermission(m.name)
	m.public = strings.HasPrefix(m.name, healthServicePrefix) || slices.Contains(r.public, m.name)
	_, m.soGated = authmw.SOPermissions[m.permission]
	if m.public && m.soGated {
		r.err = &PublicSOModuleMethodError{Module: r.module, Method: m.name, Permission: m.permission}
		return
	}
	r.conn.methods[m.name] = m
}

// modulePermission reads a method's (qrdb.v1.permission) option from the
// proto registry as it stands now; empty means none, which Admit denies. It
// does not use authmw.LookupGRPCFromDescriptor, whose cache keeps a miss made
// before the module registered its file (#2528).
func modulePermission(fullMethod string) permission.Permission {
	name := strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", ".")
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return ""
	}
	opts, ok := desc.Options().(*descriptorpb.MethodOptions)
	if !ok || opts == nil || !proto.HasExtension(opts, qrdbv1.E_Permission) {
		return ""
	}
	value, _ := proto.GetExtension(opts, qrdbv1.E_Permission).(string)
	return permission.Permission(value)
}

// Close refuses every later call with *transport.ClosedError, cancels the
// calls in progress, and waits up to five seconds for their handlers to
// return. A handler that ignores its context may outlive Close; that is
// logged. Close, not a seal, is what cancels an admitted unary call.
func (c *ModuleConn) Close() error {
	c.mu.Lock()
	c.closed = true
	enders := make([]func(error), 0, len(c.live))
	for _, end := range c.live {
		enders = append(enders, end)
	}
	c.mu.Unlock()
	for _, end := range enders {
		end(refusalError(&transport.ClosedError{}))
	}

	idle := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(idle)
	}()
	timer := time.NewTimer(moduleCloseWait)
	defer timer.Stop()
	select {
	case <-idle:
	case <-timer.C:
		slog.Warn("embedded: module handlers still running after their connection closed", "waited", moduleCloseWait)
	}
	return nil
}

// enter records a call in progress, ended early by end. leave must be called
// when its handler has returned.
func (c *ModuleConn) enter(end func(error)) (leave func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, refusalError(&transport.ClosedError{})
	}
	id := c.nextID
	c.nextID++
	c.live[id] = end
	c.wg.Add(1)
	return func() {
		c.mu.Lock()
		delete(c.live, id)
		c.mu.Unlock()
		c.wg.Done()
	}, nil
}

func (c *ModuleConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// lookup finds a method, or answers as a gRPC server does for one it lacks.
func (c *ModuleConn) lookup(fullMethod string, stream bool) (*moduleMethod, error) {
	if m, ok := c.methods[fullMethod]; ok {
		if stream != (m.stream != nil) {
			return nil, status.Errorf(codes.Unimplemented, "method %s does not match the call: streaming is %t", fullMethod, m.stream != nil)
		}
		return m, nil
	}
	service, method, _ := strings.Cut(strings.TrimPrefix(fullMethod, "/"), "/")
	if _, ok := c.services[service]; !ok {
		return nil, status.Errorf(codes.Unimplemented, "unknown service %s", service)
	}
	return nil, status.Errorf(codes.Unimplemented, "unknown method %s for service %s", method, service)
}

// begin takes a call from its arguments to the context its handler runs with,
// or refuses it.
func (c *ModuleConn) begin(ctx context.Context, fullMethod string, stream bool, opts []grpc.CallOption) (context.Context, *moduleMethod, *moduleCallOptions, error) {
	if c.isClosed() {
		return nil, nil, nil, refusalError(&transport.ClosedError{})
	}
	m, err := c.lookup(fullMethod, stream)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, status.FromContextError(err).Err()
	}
	callOpts, err := readModuleCallOptions(opts)
	if err != nil {
		return nil, nil, nil, err
	}
	hctx, err := c.admit(ctx, m)
	if err != nil {
		return nil, nil, nil, refusalError(err)
	}
	// The tenant and the database the call acts on may be sealed while the
	// node is not.
	if err := c.t.streamRefusal(m.name, tenant.FromContext(hctx), tenant.DatabaseFromContext(hctx)); err != nil {
		return nil, nil, nil, cutOffError(err)
	}
	return hctx, m, callOpts, nil
}

// admit passes the call through the embedded transport's gates and
// AuthMiddleware.Admit. The returned context is the handler's: Admit decides
// on the caller, tenant, database and metadata the handler then runs with.
func (c *ModuleConn) admit(ctx context.Context, m *moduleMethod) (context.Context, error) {
	call := authmw.Call{
		Method:     m.name,
		Transport:  authmw.TransportEmbedded,
		Permission: m.permission,
		Public:     m.public,
		Source:     moduleCallSource,
	}
	if m.public {
		if err := c.t.gate(m.name); err != nil {
			return nil, err
		}
		if err := c.t.ceremonyAdmitAuthorized(ctx, m.name); err != nil {
			return nil, c.t.ceremonyRefused(ctx, m.name, err)
		}
		// A network listener does not authenticate the caller of a public
		// method, so its handler sees no caller here either.
		ctx = moduleHandlerContext(tenant.WithTenantID(auth.WithIdentity(ctx, nil), ""))
		if err := c.t.authMW.Admit(ctx, call); err != nil {
			return nil, err
		}
		return ctx, nil
	}

	ctx, err := c.t.admit(ctx, m.name)
	if err != nil {
		return nil, err
	}
	if id := auth.IdentityFromContext(ctx); id != nil {
		ctx = tenant.WithTenantID(ctx, tenantid.Normalize(id.TenantID))
	}
	if m.soGated && c.soDualFactor {
		return nil, &authmw.SOFactorError{Reason: authmw.SOReasonInsecureTransport}
	}
	// Only now: a context binder must not take the call's outgoing metadata
	// for metadata a client sent.
	ctx = moduleHandlerContext(ctx)
	if err := c.t.authMW.Admit(ctx, call); err != nil {
		return nil, err
	}
	return ctx, nil
}

// moduleHandlerContext gives a handler the call's own metadata, peer and
// database scope, and nothing of a call the caller is itself serving.
func moduleHandlerContext(ctx context.Context) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	ctx = metadata.NewIncomingContext(ctx, md)
	ctx = metadata.NewOutgoingContext(ctx, metadata.MD{})
	ctx = peer.NewContext(ctx, modulePeer())
	// Without the metadata key, a database already bound to the context (the
	// embedded way to select one) stays; otherwise it is the default one.
	db := tenant.DatabaseFromContext(ctx)
	if v := md.Get(moduleDatabaseKey); len(v) > 0 && v[0] != "" {
		db = v[0]
	}
	return tenant.WithDatabase(ctx, db)
}

// moduleAddr is the address of both ends of an in-process call.
type moduleAddr struct{}

func (moduleAddr) Network() string { return moduleCallSource }
func (moduleAddr) String() string  { return moduleCallSource }

func modulePeer() *peer.Peer {
	var addr net.Addr = moduleAddr{}
	return &peer.Peer{Addr: addr, LocalAddr: addr}
}

// moduleCallOptions holds the call options an in-process call honours.
type moduleCallOptions struct {
	headers  []*metadata.MD
	trailers []*metadata.MD
}

func readModuleCallOptions(opts []grpc.CallOption) (*moduleCallOptions, error) {
	out := &moduleCallOptions{}
	for _, opt := range opts {
		switch o := opt.(type) {
		case grpc.HeaderCallOption:
			out.headers = append(out.headers, o.HeaderAddr)
		case grpc.TrailerCallOption:
			out.trailers = append(out.trailers, o.TrailerAddr)
		case grpc.PeerCallOption:
			*o.PeerAddr = *modulePeer()
		case grpc.PerRPCCredsCallOption:
			// Dropping them would run the call as somebody else.
			return nil, status.Error(codes.InvalidArgument,
				"an in-process call takes its caller from the context, not from per-RPC credentials")
		}
	}
	return out, nil
}

// deliver writes the call's metadata where the options asked for it.
func (o *moduleCallOptions) deliver(h *moduleHeaders) {
	header, trailer := h.snapshot()
	for _, addr := range o.headers {
		*addr = header.Copy()
	}
	for _, addr := range o.trailers {
		*addr = trailer.Copy()
	}
}

// Invoke implements grpc.ClientConnInterface.
func (c *ModuleConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	hctx, m, callOpts, err := c.begin(ctx, method, false, opts)
	if err != nil {
		return err
	}
	hctx, cancel := context.WithCancelCause(hctx)
	defer cancel(nil)
	leave, err := c.enter(cancel)
	if err != nil {
		return err
	}
	defer leave()

	headers := newModuleHeaders(m.name)
	defer callOpts.deliver(headers)
	resp, err := runUnary(grpc.NewContextWithServerTransportStream(hctx, headers), m, args)
	if err != nil {
		var closed *moduleCallError
		if errors.As(context.Cause(hctx), &closed) {
			return closed
		}
		return handlerError(err)
	}
	// A handler may answer without having looked at its context. The caller of
	// a call that ended meanwhile gets no reply, as over a listener.
	if err := hctx.Err(); err != nil {
		var closed *moduleCallError
		if errors.As(context.Cause(hctx), &closed) {
			return closed
		}
		return status.FromContextError(err).Err()
	}
	return copyMessage(reply, resp)
}

func runUnary(ctx context.Context, m *moduleMethod, args any) (resp any, err error) {
	defer recoverHandler(m.name, &err)
	return m.unary.Handler(m.impl, ctx, func(in any) error { return copyMessage(in, args) }, nil)
}

// recoverHandler turns a handler's panic into the answer a listener gives.
func recoverHandler(method string, err *error) {
	if p := recover(); p != nil {
		slog.Error("embedded: module handler panicked", "method", method, "panic", p, "stack", string(debug.Stack()))
		*err = status.Error(codes.Internal, "internal server error")
	}
}

// handlerError is a handler's error as a gRPC client sees it.
func handlerError(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	return status.FromContextError(err).Err()
}

// copyMessage makes dst a copy of src. Two Go types of one message (generated
// and dynamic) are copied through the wire form.
func copyMessage(dst, src any) error {
	to, ok := dst.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "in-process call: %T is not a proto message", dst)
	}
	from, ok := src.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "in-process call: %T is not a proto message", src)
	}
	toDesc, fromDesc := to.ProtoReflect().Descriptor(), from.ProtoReflect().Descriptor()
	if toDesc == fromDesc {
		proto.Reset(to)
		proto.Merge(to, from)
		return nil
	}
	if toDesc.FullName() != fromDesc.FullName() {
		return status.Errorf(codes.Internal, "in-process call: message is %s, want %s", fromDesc.FullName(), toDesc.FullName())
	}
	wire, err := proto.Marshal(from)
	if err != nil {
		return status.Errorf(codes.Internal, "in-process call: marshal %s: %v", fromDesc.FullName(), err)
	}
	if err := proto.Unmarshal(wire, to); err != nil {
		return status.Errorf(codes.Internal, "in-process call: unmarshal %s: %v", toDesc.FullName(), err)
	}
	return nil
}

// moduleHeaders is the header and trailer of one call. It is the
// grpc.ServerTransportStream grpc.SetHeader and its siblings reach through
// the handler's context, so they never touch a call the caller is serving.
type moduleHeaders struct {
	method string
	sent   chan struct{}

	mu      sync.Mutex
	isSent  bool
	header  metadata.MD
	trailer metadata.MD
}

var _ grpc.ServerTransportStream = (*moduleHeaders)(nil)

func newModuleHeaders(method string) *moduleHeaders {
	return &moduleHeaders{method: method, sent: make(chan struct{})}
}

// Method implements grpc.ServerTransportStream.
func (h *moduleHeaders) Method() string { return h.method }

// SetHeader implements grpc.ServerTransportStream.
func (h *moduleHeaders) SetHeader(md metadata.MD) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isSent {
		return status.Error(codes.Internal, "the header was already sent")
	}
	h.header = metadata.Join(h.header, md)
	return nil
}

// SendHeader implements grpc.ServerTransportStream.
func (h *moduleHeaders) SendHeader(md metadata.MD) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isSent {
		return status.Error(codes.Internal, "the header was already sent")
	}
	h.header = metadata.Join(h.header, md)
	h.isSent = true
	close(h.sent)
	return nil
}

// flush sends the header if the handler has not.
func (h *moduleHeaders) flush() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.isSent {
		h.isSent = true
		close(h.sent)
	}
}

// SetTrailer implements grpc.ServerTransportStream.
func (h *moduleHeaders) SetTrailer(md metadata.MD) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.trailer = metadata.Join(h.trailer, md)
	return nil
}

func (h *moduleHeaders) snapshot() (header, trailer metadata.MD) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.header.Copy(), h.trailer.Copy()
}
