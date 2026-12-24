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

package embedded

import (
	"context"
	"errors"
	"io"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// moduleStreamBuffer is how many messages a stream holds in each direction
// before its sender waits for the receiver.
const moduleStreamBuffer = 16

// moduleStream is one in-process stream: the state its client and server
// faces share.
type moduleStream struct {
	method   *moduleMethod
	headers  *moduleHeaders
	requests chan proto.Message
	// halfClosed is closed by the client's CloseSend.
	halfClosed chan struct{}
	responses  chan proto.Message

	// ctx is the handler's context; cancel ends it with the stream.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// The stream ends once: with the handler's result, or cut off by its
	// caller's context, a seal, or the connection's Close. err and cutOff are
	// written before done is closed and never after.
	endOnce sync.Once
	done    chan struct{}
	err     error
	// cutOff drops the responses the client has not read.
	cutOff bool
}

func (s *moduleStream) end(err error, cutOff bool) {
	s.endOnce.Do(func() {
		s.err, s.cutOff = err, cutOff
		s.headers.flush()
		close(s.done)
		s.cancel(err)
	})
}

func (s *moduleStream) cut(err error) { s.end(err, true) }

// NewStream implements grpc.ClientConnInterface. A server-streaming,
// client-streaming or bidirectional method is carried alike.
func (c *ModuleConn) NewStream(ctx context.Context, _ *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	hctx, m, callOpts, err := c.begin(ctx, method, true, opts)
	if err != nil {
		return nil, err
	}
	headers := newModuleHeaders(m.name)
	s := &moduleStream{
		method:     m,
		headers:    headers,
		requests:   make(chan proto.Message, moduleStreamBuffer),
		halfClosed: make(chan struct{}),
		responses:  make(chan proto.Message, moduleStreamBuffer),
		done:       make(chan struct{}),
	}
	s.ctx, s.cancel = context.WithCancelCause(grpc.NewContextWithServerTransportStream(hctx, headers))

	release, err := c.guardStream(s)
	if err != nil {
		s.cancel(err)
		return nil, err
	}
	leave, err := c.enter(s.cut)
	if err != nil {
		s.cut(err)
		release()
		return nil, err
	}
	stopWatch := context.AfterFunc(ctx, func() { s.cut(status.FromContextError(ctx.Err()).Err()) })
	go func() {
		defer leave()
		defer release()
		defer stopWatch()
		s.end(handlerError(s.serve()), false)
	}()
	return &moduleClientStream{s: s, ctx: ctx, opts: callOpts}, nil
}

// guardStream subscribes the stream to the node's seals and then asks the
// gates again, so a seal that lands after admission refuses the stream or
// ends it. release drops the subscription.
func (c *ModuleConn) guardStream(s *moduleStream) (release func(), err error) {
	streams := c.t.sealStreams
	if streams == nil {
		return func() {}, nil
	}
	tenantID, db := tenant.FromContext(s.ctx), tenant.DatabaseFromContext(s.ctx)
	sub, err := streams.SubscribeTenantServing(tenantID, func() error {
		return c.t.streamRefusal(s.method.name, tenantID, db)
	})
	if err != nil {
		return nil, cutOffError(err)
	}
	go func() {
		select {
		case <-sub.Done():
			s.cut(cutOffError(sub.Cause()))
		case <-s.done:
		}
	}()
	return sub.Release, nil
}

func (s *moduleStream) serve() (err error) {
	defer recoverHandler(s.method.name, &err)
	return s.method.stream.Handler(s.method.impl, &moduleServerStream{s: s})
}

// moduleServerStream is the handler's face of a stream.
type moduleServerStream struct{ s *moduleStream }

var _ grpc.ServerStream = (*moduleServerStream)(nil)

func (v *moduleServerStream) Context() context.Context        { return v.s.ctx }
func (v *moduleServerStream) SetHeader(md metadata.MD) error  { return v.s.headers.SetHeader(md) }
func (v *moduleServerStream) SendHeader(md metadata.MD) error { return v.s.headers.SendHeader(md) }
func (v *moduleServerStream) SetTrailer(md metadata.MD)       { _ = v.s.headers.SetTrailer(md) }

// SendMsg implements grpc.ServerStream.
func (v *moduleServerStream) SendMsg(m any) error {
	msg, err := cloneMessage(m)
	if err != nil {
		return err
	}
	v.s.headers.flush()
	select {
	case <-v.s.done:
		return v.s.ended()
	default:
	}
	select {
	case v.s.responses <- msg:
		return nil
	case <-v.s.done:
		return v.s.ended()
	}
}

// RecvMsg implements grpc.ServerStream.
func (v *moduleServerStream) RecvMsg(m any) error {
	s := v.s
	select {
	case <-s.done:
		return s.ended()
	default:
	}
	select {
	case msg := <-s.requests:
		return copyMessage(m, msg)
	case <-s.done:
		return s.ended()
	case <-s.halfClosed:
	}
	// The client sends nothing after CloseSend, so what is buffered is all.
	select {
	case msg := <-s.requests:
		return copyMessage(m, msg)
	default:
		return io.EOF
	}
}

// ended is what a handler that uses a stream after its end is told.
func (s *moduleStream) ended() error {
	if s.err != nil {
		return s.err
	}
	return status.Error(codes.Canceled, "the stream has ended")
}

// moduleClientStream is the caller's face of a stream.
type moduleClientStream struct {
	s    *moduleStream
	ctx  context.Context
	opts *moduleCallOptions

	closeOnce sync.Once
	// answered is set once a method that answers with one message has.
	answered bool
}

var _ grpc.ClientStream = (*moduleClientStream)(nil)

// Context implements grpc.ClientStream.
func (v *moduleClientStream) Context() context.Context { return v.ctx }

// Header implements grpc.ClientStream. It waits for the handler's header.
func (v *moduleClientStream) Header() (metadata.MD, error) {
	<-v.s.headers.sent
	header, _ := v.s.headers.snapshot()
	return header, nil
}

// Trailer implements grpc.ClientStream.
func (v *moduleClientStream) Trailer() metadata.MD {
	select {
	case <-v.s.done:
		_, trailer := v.s.headers.snapshot()
		return trailer
	default:
		return nil
	}
}

// CloseSend implements grpc.ClientStream.
func (v *moduleClientStream) CloseSend() error {
	v.closeOnce.Do(func() { close(v.s.halfClosed) })
	return nil
}

// SendMsg implements grpc.ClientStream. Once the stream has ended it returns
// io.EOF, and RecvMsg the reason; for a method that takes one request it
// returns nil, as a gRPC connection does.
func (v *moduleClientStream) SendMsg(m any) error {
	select {
	case <-v.s.halfClosed:
		return status.Error(codes.Internal, "SendMsg called after CloseSend")
	default:
	}
	msg, err := cloneMessage(m)
	if err != nil {
		v.s.cut(err)
		return err
	}
	select {
	case <-v.s.done:
		return v.sendEnded()
	default:
	}
	select {
	case v.s.requests <- msg:
		return nil
	case <-v.s.done:
		return v.sendEnded()
	}
}

func (v *moduleClientStream) sendEnded() error {
	if v.s.method.stream.ClientStreams {
		return io.EOF
	}
	return nil
}

// RecvMsg implements grpc.ClientStream. It returns io.EOF when the stream
// ended well.
func (v *moduleClientStream) RecvMsg(m any) error {
	err := v.recv(m)
	if err != nil {
		// A message that cannot be read ends the stream, so its handler does
		// not wait for a caller that has given up.
		if !errors.Is(err, io.EOF) {
			v.s.cut(err)
		}
		v.opts.deliver(v.s.headers)
	}
	return err
}

func (v *moduleClientStream) recv(m any) error {
	if v.answered {
		return io.EOF
	}
	msg, err := v.next()
	if v.s.method.stream.ServerStreams {
		if err != nil {
			return err
		}
		return copyMessage(m, msg)
	}
	// One answer, valid only once the handler has returned without error.
	if errors.Is(err, io.EOF) {
		return status.Error(codes.Internal, "the method returned no response")
	}
	if err != nil {
		return err
	}
	if _, err := v.next(); err == nil {
		return status.Error(codes.Internal, "the method returned more than one response")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	if err := copyMessage(m, msg); err != nil {
		return err
	}
	v.answered = true
	v.opts.deliver(v.s.headers)
	return nil
}

// next is the next response, or io.EOF or the error the stream ended with.
func (v *moduleClientStream) next() (proto.Message, error) {
	s := v.s
	select {
	case <-s.done:
	default:
		select {
		case msg := <-s.responses:
			return msg, nil
		case <-s.done:
		}
	}
	if !s.cutOff {
		select {
		case msg := <-s.responses:
			return msg, nil
		default:
		}
	}
	if s.err == nil {
		return nil, io.EOF
	}
	return nil, s.err
}

func cloneMessage(m any) (proto.Message, error) {
	msg, ok := m.(proto.Message)
	if !ok {
		return nil, status.Errorf(codes.Internal, "in-process call: %T is not a proto message", m)
	}
	return proto.Clone(msg), nil
}
