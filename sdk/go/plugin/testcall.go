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
	"sync"
	"time"

	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// Client is a connection to the plugin's services for a caller: every call on
// it reaches the plugin with caller as its call context, and with the deadline
// of the call's own context. Pass it to the generated NewXClient function.
// Metadata and call options have no effect, since the contract carries none.
//
// The plugin takes calls between WaitReady and Stop. It must refuse a caller
// without a Principal.
func (h *TestHost) Client(caller CallInfo) grpc.ClientConnInterface {
	return &testClient{h, caller}
}

type testClient struct {
	host   *TestHost
	caller CallInfo
}

func (c *testClient) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	stream, err := c.NewStream(ctx, &grpc.StreamDesc{}, method, opts...)
	if err != nil {
		return err
	}
	if err := stream.SendMsg(args); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	return stream.RecvMsg(reply)
}

func (c *testClient) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	h := c.host
	ctx, cancel := context.WithCancel(ctx)
	call := &testCall{
		ctx:       ctx,
		host:      h,
		manyReply: desc.ServerStreams,
		requests:  make(chan []byte),
		responses: make(chan []byte),
		done:      make(chan struct{}),
	}
	go func() {
		defer cancel()
		select {
		case <-ctx.Done():
			err := status.FromContextError(ctx.Err()).Err()
			call.finish(err, err)
		case <-call.done:
		}
	}()
	if err := h.send(func() (*pluginv1.ConnectResponse, error) {
		if !isClosed(h.ready) || h.stopping || isClosed(h.ended) {
			return nil, status.Error(codes.Unavailable, "the plugin takes no calls: it is not ready or is stopping")
		}
		h.lastID++
		h.offered[h.lastID] = call
		h.open[call] = struct{}{}
		info := &pluginv1.CallContext{
			Principal: c.caller.Principal,
			TenantId:  c.caller.TenantID,
			RequestId: c.caller.RequestID,
		}
		if deadline, ok := ctx.Deadline(); ok {
			info.Deadline = timestamppb.New(deadline)
		}
		return &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Call{Call: &pluginv1.Call{
			Id: h.lastID, Method: method, Context: info,
		}}}, nil
	}); err != nil {
		call.finish(err, err)
		return nil, err
	}
	return call, nil
}

// testCall is one call of a TestHost. The caller holds it as a
// grpc.ClientStream, and answer joins it to the stream the plugin opens.
type testCall struct {
	ctx       context.Context
	host      *TestHost
	manyReply bool        // the method streams its responses
	closed    bool        // the caller has closed its side; the caller's alone
	requests  chan []byte // closed after the last
	responses chan []byte

	once      sync.Once
	done      chan struct{} // closed when the call has ended, after the errors are set
	callerErr error         // what the caller gets; nil is OK
	answerErr error         // what the plugin's Answer stream ends with
}

var _ grpc.ClientStream = (*testCall)(nil)

// finish ends the call. Only the first end counts.
func (c *testCall) finish(callerErr, answerErr error) {
	c.once.Do(func() {
		c.callerErr, c.answerErr = callerErr, answerErr
		close(c.done)
		c.host.mu.Lock()
		delete(c.host.open, c)
		c.host.mu.Unlock()
	})
}

// answer joins an Answer stream to the call it accepts.
func (h *TestHost) answer(stream pluginv1.PluginService_AnswerServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	accept, ok := req.GetMessage().(*pluginv1.AnswerRequest_Accept)
	if !ok {
		return unexpected(req.GetMessage())
	}
	h.mu.Lock()
	c, ok := h.offered[accept.Accept.GetCallId()]
	delete(h.offered, accept.Accept.GetCallId())
	h.mu.Unlock()
	if !ok {
		return &fault{codes.NotFound, "Accept names no call that waits for one"}
	}
	// A send can wait for the plugin to read. The stream's end, when this
	// returns, ends that wait.
	go c.sendRequests(stream)
	go c.receive(stream)
	<-c.done
	return c.answerErr
}

func (c *testCall) sendRequests(stream pluginv1.PluginService_AnswerServer) {
	for {
		var resp *pluginv1.AnswerResponse
		select {
		case <-c.done:
			return
		case payload, ok := <-c.requests:
			if ok {
				resp = &pluginv1.AnswerResponse{Message: &pluginv1.AnswerResponse_Payload{Payload: payload}}
			} else {
				resp = &pluginv1.AnswerResponse{Message: &pluginv1.AnswerResponse_EndOfRequests{EndOfRequests: &pluginv1.EndOfRequests{}}}
			}
		}
		// A failed send means a broken stream, which receive hears of itself.
		if err := stream.Send(resp); err != nil || resp.GetEndOfRequests() != nil {
			return
		}
	}
}

func (c *testCall) receive(stream pluginv1.PluginService_AnswerServer) {
	for {
		req, err := stream.Recv()
		if err != nil {
			// A plugin that keeps the deadline can leave before our timer fires.
			if d, ok := c.ctx.Deadline(); ok && !time.Now().Before(d) {
				late := status.FromContextError(context.DeadlineExceeded).Err()
				c.finish(late, late)
				return
			}
			c.finish(status.Errorf(codes.Unavailable, "the plugin ended the call without Result: %v", err),
				&fault{codes.FailedPrecondition, "the end of Answer without Result"})
			return
		}
		switch msg := req.GetMessage().(type) {
		case *pluginv1.AnswerRequest_Payload:
			select {
			case c.responses <- msg.Payload:
			case <-c.done:
				return
			}
		case *pluginv1.AnswerRequest_Result:
			c.finish(status.ErrorProto(&spb.Status{
				Code:    msg.Result.GetCode(),
				Message: msg.Result.GetMessage(),
				Details: msg.Result.GetDetails(),
			}), nil)
			return
		default:
			err := unexpected(msg)
			c.finish(status.Error(codes.Internal, err.Error()), err)
			return
		}
	}
}

func (c *testCall) Context() context.Context { return c.ctx }

// Header returns nothing: the contract carries no headers.
func (c *testCall) Header() (metadata.MD, error) { return nil, nil }

// Trailer returns nothing: the contract carries no trailers.
func (c *testCall) Trailer() metadata.MD { return nil }

func (c *testCall) CloseSend() error {
	if !c.closed {
		c.closed = true
		close(c.requests)
	}
	return nil
}

func (c *testCall) SendMsg(m any) error {
	if c.closed {
		return status.Error(codes.Internal, "SendMsg called after CloseSend")
	}
	msg, ok := m.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "%T is not a protobuf message", m)
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return status.Errorf(codes.Internal, "write request message: %v", err)
	}
	select {
	case c.requests <- payload:
		return nil
	case <-c.done:
		return io.EOF // RecvMsg returns why
	}
}

// RecvMsg returns io.EOF after the last response of a call that ended well.
// Like gRPC's own, for a method with one response it waits for the call's end.
func (c *testCall) RecvMsg(m any) error {
	msg, ok := m.(proto.Message)
	if !ok {
		return status.Errorf(codes.Internal, "%T is not a protobuf message", m)
	}
	payload, err := c.next()
	if err != nil {
		if !c.manyReply && errors.Is(err, io.EOF) {
			return status.Error(codes.Internal, "the plugin ended the call with OK and no response message")
		}
		return err
	}
	if err := proto.Unmarshal(payload, msg); err != nil {
		err := status.Errorf(codes.Internal, "read response message: %v", err)
		c.finish(err, err)
		return err
	}
	if c.manyReply {
		return nil
	}
	if _, err := c.next(); err == nil {
		err := status.Error(codes.Internal, "the plugin sent a second response message to a method with one")
		c.finish(err, err)
		return err
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func (c *testCall) next() ([]byte, error) {
	select {
	case payload := <-c.responses:
		return payload, nil
	case <-c.done:
		if c.callerErr == nil {
			return nil, io.EOF
		}
		return nil, c.callerErr
	}
}
