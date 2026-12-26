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

package plugin

import (
	"context"
	"errors"
	"io"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// answer serves one call on an Answer stream of its own, to the stream's end.
func (s *session) answer(ctx context.Context, call *pluginv1.Call) {
	caller := call.GetContext()
	log := s.reg.log.With("method", call.GetMethod(), "request_id", caller.GetRequestId())

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if d := caller.GetDeadline(); d != nil {
		ctx, cancel = context.WithDeadline(ctx, d.AsTime())
		defer cancel()
	}
	// The host has applied its own limit to a message; ours would only refuse
	// one the host let through.
	stream, err := s.client.Answer(ctx, grpc.MaxCallRecvMsgSize(math.MaxInt32), grpc.MaxCallSendMsgSize(math.MaxInt32))
	if err != nil {
		log.Warn("call not accepted", "error", err)
		return
	}
	if err := stream.Send(&pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Accept{
		Accept: &pluginv1.Accept{CallId: call.GetId()},
	}}); err != nil {
		log.Warn("call not accepted", "error", err)
		return
	}

	handlerCtx, cancelHandler := context.WithCancel(context.WithValue(ctx, callInfoKey{}, CallInfo{
		Principal: caller.GetPrincipal(),
		TenantID:  caller.GetTenantId(),
		RequestID: caller.GetRequestId(),
	}))
	defer cancelHandler()
	a := &answerStream{
		ctx:      handlerCtx,
		stream:   stream,
		requests: make(chan []byte),
		done:     make(chan struct{}),
		ended:    make(chan struct{}),
	}
	go a.receive(cancelHandler)

	var result *status.Status
	if caller.GetPrincipal() == "" {
		result = status.New(codes.Unauthenticated, "the call names no caller")
	} else {
		result = statusOf(s.handle(call.GetMethod(), a))
	}
	close(a.done)
	if err := stream.Send(&pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Result{Result: &pluginv1.Result{
		Code:    result.Proto().GetCode(),
		Message: result.Message(),
		Details: result.Proto().GetDetails(),
	}}}); err != nil && !errors.Is(err, io.EOF) {
		log.Warn("call result not sent", "error", err)
		return
	}
	if err := stream.CloseSend(); err != nil {
		log.Warn("call not closed", "error", err)
		return
	}
	// The host ends the stream when it has the result. Leaving before that
	// would cancel the stream and could lose the result.
	<-a.ended
}

// handle runs the method's handler.
func (s *session) handle(name string, a *answerStream) error {
	m, ok := s.reg.methods[name]
	switch {
	case !ok:
		return status.Errorf(codes.Unimplemented, "unknown method %s", name)
	case m.stream != nil:
		return m.stream.Handler(m.impl, a)
	}
	reply, err := m.unary.Handler(m.impl, a.ctx, func(req any) error {
		err := a.RecvMsg(req)
		if errors.Is(err, io.EOF) {
			return status.Error(codes.Internal, "the call has no request message")
		}
		return err
	}, nil)
	if err != nil {
		return err
	}
	return a.SendMsg(reply)
}

// statusOf is the status a gRPC server gives a handler's error.
func statusOf(err error) *status.Status {
	st, ok := status.FromError(err)
	if !ok {
		st = status.FromContextError(err)
	}
	return st
}

// answerStream is an Answer stream as the grpc.ServerStream a handler serves.
type answerStream struct {
	ctx      context.Context
	stream   pluginv1.PluginService_AnswerClient
	requests chan []byte   // the request messages; closed after the last
	done     chan struct{} // closed when the handler has returned
	ended    chan struct{} // closed when the stream has ended
}

var _ grpc.ServerStream = (*answerStream)(nil)

// receive hands the request messages to the handler and cancels it when the
// host ends the stream. It holds at most one message the handler has not
// taken, so the stream's flow control reaches the caller; while it holds one,
// the handler hears of the end when it next receives or sends.
func (a *answerStream) receive(cancel context.CancelFunc) {
	defer close(a.ended)
	defer cancel()
	open := true
	for {
		resp, err := a.stream.Recv()
		if err != nil {
			return
		}
		switch msg := resp.GetMessage().(type) {
		case *pluginv1.AnswerResponse_Payload:
			if !open {
				return // out of order: the call is cancelled
			}
			select {
			case a.requests <- msg.Payload:
			case <-a.done:
			case <-a.ctx.Done():
			}
		case *pluginv1.AnswerResponse_EndOfRequests:
			if !open {
				return
			}
			open = false
			close(a.requests)
		default:
			return
		}
	}
}

func (a *answerStream) Context() context.Context { return a.ctx }

func (a *answerStream) RecvMsg(m any) error {
	msg, ok := m.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "%T is not a protobuf message", m)
	}
	select {
	case payload, ok := <-a.requests:
		if !ok {
			return io.EOF
		}
		if err := proto.Unmarshal(payload, msg); err != nil {
			return status.Errorf(codes.Internal, "read request message: %v", err)
		}
		return nil
	case <-a.ctx.Done():
		return status.FromContextError(a.ctx.Err()).Err()
	}
}

func (a *answerStream) SendMsg(m any) error {
	msg, ok := m.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "%T is not a protobuf message", m)
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return status.Errorf(codes.Internal, "write response message: %v", err)
	}
	err = a.stream.Send(&pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Payload{Payload: payload}})
	if errors.Is(err, io.EOF) {
		return status.Error(codes.Canceled, "the call has ended")
	}
	return err
}

var errMetadata = status.Error(codes.Unimplemented, "the plugin contract carries no headers or trailers")

func (a *answerStream) SetHeader(metadata.MD) error  { return errMetadata }
func (a *answerStream) SendHeader(metadata.MD) error { return errMetadata }

// SetTrailer drops the trailer: grpc.ServerStream gives it no way to fail.
func (a *answerStream) SetTrailer(metadata.MD) {}
