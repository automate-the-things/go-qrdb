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
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

const echoManifest = `apiVersion: plugin.v1
id: com.example.echo
version: 1.0.0
contract: ">=1.0.0 <2.0.0"
kinds: [sandboxed]
services:
  - name: com.example.echo.v1.EchoService
    descriptorSet: echo.binpb
`

const (
	unaryMethod  = "/com.example.echo.v1.EchoService/Unary"
	streamMethod = "/com.example.echo.v1.EchoService/Stream"
	waitTime     = 20 * time.Second
	childEnv     = "PLUGIN_TEST_CHILD"
)

// TestMain runs the test binary as a plugin executable when a test starts it
// as one.
func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		Main(newEcho())
		return
	}
	os.Exit(m.Run())
}

type echoServer interface {
	Unary(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
	Stream(grpc.ServerStream) error
}

// echoDesc is what protoc-gen-go-grpc generates for a service with one unary
// and one bidirectional method.
var echoDesc = grpc.ServiceDesc{
	ServiceName: "com.example.echo.v1.EchoService",
	HandlerType: (*echoServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Unary",
		Handler: func(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			in := new(wrapperspb.StringValue)
			if err := dec(in); err != nil {
				return nil, err
			}
			return srv.(echoServer).Unary(ctx, in)
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Stream",
		Handler:       func(srv any, stream grpc.ServerStream) error { return srv.(echoServer).Stream(stream) },
		ServerStreams: true,
		ClientStreams: true,
	}},
}

// echo is the plugin under test. A nil field does the ordinary thing.
type echo struct {
	manifest string
	register func(Host) error
	unary    func(context.Context, string) (string, error)
	stream   func(grpc.ServerStream) error
}

func newEcho() *echo { return &echo{manifest: echoManifest} }

func (e *echo) Manifest() []byte { return []byte(e.manifest) }

func (e *echo) Register(h Host) error {
	if e.register != nil {
		return e.register(h)
	}
	h.RegisterService(&echoDesc, e)
	return nil
}

func (e *echo) Unary(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	if e.unary == nil {
		return in, nil
	}
	out, err := e.unary(ctx, in.GetValue())
	if err != nil {
		return nil, err
	}
	return wrapperspb.String(out), nil
}

func (e *echo) Stream(stream grpc.ServerStream) error { return e.stream(stream) }

// testHost serves PluginService on a socket and hands each stream to the test,
// which plays the host on it.
type testHost struct {
	pluginv1.UnimplementedPluginServiceServer
	socket   string
	server   *grpc.Server
	connects chan *hostStream[pluginv1.PluginService_ConnectServer]
	answers  chan *hostStream[pluginv1.PluginService_AnswerServer]
}

type hostStream[S grpc.ServerStream] struct {
	S    S
	done chan error
}

// end ends the stream from the host's side.
func (s *hostStream[S]) end(err error) { s.done <- err }

func (h *testHost) Connect(stream pluginv1.PluginService_ConnectServer) error {
	s := &hostStream[pluginv1.PluginService_ConnectServer]{stream, make(chan error, 1)}
	h.connects <- s
	return <-s.done
}

func (h *testHost) Answer(stream pluginv1.PluginService_AnswerServer) error {
	s := &hostStream[pluginv1.PluginService_AnswerServer]{stream, make(chan error, 1)}
	h.answers <- s
	select {
	case err := <-s.done:
		return err
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

func newTestHost(t *testing.T) *testHost {
	t.Helper()
	dir, err := os.MkdirTemp("", "plugin") // t.TempDir can pass a socket path's limit
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	h := &testHost{
		socket:   filepath.Join(dir, "a %2f?#.sock"), // no part of a path is special
		server:   grpc.NewServer(),
		connects: make(chan *hostStream[pluginv1.PluginService_ConnectServer], 1),
		answers:  make(chan *hostStream[pluginv1.PluginService_AnswerServer], 4),
	}
	listener, err := net.Listen("unix", h.socket)
	require.NoError(t, err)
	pluginv1.RegisterPluginServiceServer(h.server, h)
	healthpb.RegisterHealthServer(h.server, health.NewServer()) // stands for the platform's API
	served := make(chan error, 1)
	go func() { served <- h.server.Serve(listener) }()
	t.Cleanup(func() {
		h.server.Stop()
		if err := <-served; !errors.Is(err, grpc.ErrServerStopped) { // stopped before it served
			require.NoError(t, err)
		}
	})
	return h
}

func within[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(waitTime):
		require.FailNow(t, "no "+what)
		panic("unreachable")
	}
}

// running is a plugin on a testHost, with its Connect stream in the test's hands.
type running struct {
	t      *testing.T
	host   *testHost
	conn   *hostStream[pluginv1.PluginService_ConnectServer]
	result chan error
	cancel context.CancelFunc
}

// start runs p to the point where the host has read Register.
func start(t *testing.T, p Plugin) *running {
	t.Helper()
	h := newTestHost(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := &running{t: t, host: h, result: make(chan error, 1), cancel: cancel}
	go func() { r.result <- run(ctx, p, h.socket, slog.New(slog.DiscardHandler)) }()
	t.Cleanup(cancel)
	r.conn = within(t, h.connects, "Connect")
	t.Cleanup(func() { r.conn.end(nil) })
	require.Equal(t, p.Manifest(), r.recv().GetRegister().GetManifest())
	return r
}

// startReady runs p to Ready.
func startReady(t *testing.T, p Plugin) *running {
	t.Helper()
	r := start(t, p)
	r.registered("1.2.0")
	require.NotNil(t, r.recv().GetReady())
	return r
}

func (r *running) recv() *pluginv1.ConnectRequest {
	r.t.Helper()
	req, err := r.conn.S.Recv()
	require.NoError(r.t, err)
	return req
}

func (r *running) send(resp *pluginv1.ConnectResponse) {
	r.t.Helper()
	require.NoError(r.t, r.conn.S.Send(resp))
}

func (r *running) registered(version string) {
	r.t.Helper()
	r.send(&pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Registered{
		Registered: &pluginv1.Registered{ContractVersion: version},
	}})
}

func (r *running) stop(grace time.Duration) {
	r.t.Helper()
	r.send(&pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Stop{
		Stop: &pluginv1.Stop{Grace: durationpb.New(grace)},
	}})
}

func (r *running) health(id uint64) *pluginv1.Health {
	r.t.Helper()
	r.send(&pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_HealthCheck{
		HealthCheck: &pluginv1.HealthCheck{Id: id},
	}})
	answer := r.recv().GetHealth()
	require.Equal(r.t, id, answer.GetId())
	return answer
}

// stopped checks the end every plugin asked to stop comes to.
func (r *running) stopped() {
	r.t.Helper()
	require.NotNil(r.t, r.recv().GetStopped())
	_, err := r.conn.S.Recv()
	require.ErrorIs(r.t, err, io.EOF)
	r.conn.end(nil)
	require.NoError(r.t, within(r.t, r.result, "end of the plugin"))
}

func (r *running) fails() error {
	r.t.Helper()
	err := within(r.t, r.result, "end of the plugin")
	require.Error(r.t, err)
	return err
}

func (r *running) offer(call *pluginv1.Call) {
	r.t.Helper()
	r.send(&pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Call{Call: call}})
}

// call offers a call and returns the Answer stream that accepted it.
func (r *running) call(call *pluginv1.Call) *hostCall {
	r.t.Helper()
	r.offer(call)
	c := &hostCall{t: r.t, stream: within(r.t, r.host.answers, "Answer")}
	require.Equal(r.t, call.GetId(), c.recv().GetAccept().GetCallId())
	return c
}

type hostCall struct {
	t      *testing.T
	stream *hostStream[pluginv1.PluginService_AnswerServer]
}

func (c *hostCall) recv() *pluginv1.AnswerRequest {
	c.t.Helper()
	req, err := c.stream.S.Recv()
	require.NoError(c.t, err)
	return req
}

func (c *hostCall) raw(payload []byte) {
	c.t.Helper()
	require.NoError(c.t, c.stream.S.Send(&pluginv1.AnswerResponse{Message: &pluginv1.AnswerResponse_Payload{Payload: payload}}))
}

func (c *hostCall) request(value string) {
	c.t.Helper()
	payload, err := proto.Marshal(wrapperspb.String(value))
	require.NoError(c.t, err)
	c.raw(payload)
}

func (c *hostCall) endOfRequests() {
	c.t.Helper()
	require.NoError(c.t, c.stream.S.Send(&pluginv1.AnswerResponse{Message: &pluginv1.AnswerResponse_EndOfRequests{
		EndOfRequests: &pluginv1.EndOfRequests{},
	}}))
}

func (c *hostCall) response() string {
	c.t.Helper()
	msg, ok := c.recv().GetMessage().(*pluginv1.AnswerRequest_Payload)
	require.True(c.t, ok, "want a response message")
	out := new(wrapperspb.StringValue)
	require.NoError(c.t, proto.Unmarshal(msg.Payload, out))
	return out.GetValue()
}

func (c *hostCall) result() *pluginv1.Result {
	c.t.Helper()
	res := c.recv().GetResult()
	require.NotNil(c.t, res, "want Result")
	c.stream.end(nil)
	return res
}

func callContext() *pluginv1.CallContext {
	return &pluginv1.CallContext{Principal: "alice", TenantId: "t1", RequestId: "r1"}
}

func TestMain_AnswersProtocolInOrder(t *testing.T) {
	h := newTestHost(t)
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", SocketEnv+"="+h.socket)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	r := &running{t: t, host: h, conn: within(t, h.connects, "Connect"), result: exited}
	require.Equal(t, echoManifest, string(r.recv().GetRegister().GetManifest()))
	r.registered("1.0.0")
	require.NotNil(t, r.recv().GetReady())
	require.Equal(t, pluginv1.HealthState_HEALTH_STATE_SERVING, r.health(1).GetState())
	c := r.call(&pluginv1.Call{Id: 1, Method: unaryMethod, Context: callContext()})
	c.request("hello")
	c.endOfRequests()
	require.Equal(t, "hello", c.response())
	require.Zero(t, c.result().GetCode())
	r.stop(waitTime)
	r.stopped()
	require.Empty(t, stderr.String())
}

func TestMain_ExitsWithOneOnFailure(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", SocketEnv+"=")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, 1, exit.ExitCode())
	require.Contains(t, string(out), SocketEnv+" is not set")
}

func TestRun_Refused(t *testing.T) {
	for reason, want := range map[pluginv1.Refusal]error{
		pluginv1.Refusal_REFUSAL_MANIFEST:            ErrManifest,
		pluginv1.Refusal_REFUSAL_CONTRACT_VERSION:    ErrContractVersion,
		pluginv1.Refusal_REFUSAL_DISABLED:            ErrDisabled,
		pluginv1.Refusal_REFUSAL_UNMET:               ErrUnmet,
		pluginv1.Refusal_REFUSAL_REGISTRATION_CLOSED: ErrRegistrationClosed,
		pluginv1.Refusal_REFUSAL_UNSPECIFIED:         nil,
	} {
		t.Run(reason.String(), func(t *testing.T) {
			r := start(t, newEcho())
			r.send(&pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Refused{
				Refused: &pluginv1.Refused{Reason: reason, Detail: "because"},
			}})
			err := r.fails()
			var refused *RefusedError
			require.ErrorAs(t, err, &refused)
			require.Equal(t, "because", refused.Detail)
			if want != nil {
				require.ErrorIs(t, err, want)
			} else {
				require.ErrorContains(t, err, reason.String())
			}
		})
	}
}

func TestRun_RefusesHostOutsideContractRange(t *testing.T) {
	for _, version := range []string{"2.0.0", "", "junk"} {
		t.Run(version, func(t *testing.T) {
			r := start(t, newEcho())
			r.registered(version)
			require.ErrorIs(t, r.fails(), ErrContractVersion)
		})
	}
}

func TestRun_RefusesBeforeConnecting(t *testing.T) {
	inProcess := strings.Replace(echoManifest, "[sandboxed]", "[in-process]\nbuildTags: [plugin_echo]", 1)
	for name, tc := range map[string]struct {
		plugin *echo
		want   string
	}{
		"manifest":             {&echo{manifest: "apiVersion: plugin.v9"}, "plugin.v9"},
		"kind":                 {&echo{manifest: inProcess}, `no kind "sandboxed"`},
		"register fails":       {&echo{manifest: echoManifest, register: func(Host) error { return errors.New("no luck") }}, "no luck"},
		"service missing":      {&echo{manifest: echoManifest, register: func(Host) error { return nil }}, "is not registered"},
		"wrong implementation": {&echo{manifest: echoManifest, register: func(h Host) error { h.RegisterService(&echoDesc, 1); return nil }}, "int does not implement"},
		"registered twice": {&echo{manifest: echoManifest, register: func(h Host) error {
			h.RegisterService(&echoDesc, newEcho())
			h.RegisterService(&echoDesc, newEcho())
			return nil
		}}, "registered twice"},
		"service not in the manifest": {&echo{manifest: echoManifest, register: func(h Host) error {
			h.RegisterService(&echoDesc, newEcho())
			healthpb.RegisterHealthServer(h, health.NewServer())
			return nil
		}}, "grpc.health.v1.Health is not in the manifest"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newTestHost(t)
			err := run(t.Context(), tc.plugin, h.socket, slog.New(slog.DiscardHandler))
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, h.connects)
		})
	}
}

func TestRun_LateRegistrationEndsPlugin(t *testing.T) {
	p := newEcho()
	var host Host
	p.register = func(h Host) error {
		host = h
		h.RegisterService(&echoDesc, p)
		return nil
	}
	r := startReady(t, p)
	host.OnStop(func(context.Context) error { return nil })
	require.ErrorIs(t, r.fails(), ErrRegistrationClosed)
}

func TestRun_HooksAndPlatformClient(t *testing.T) {
	var ran []string // the functions run one after another
	add := func(name string) hook {
		return func(context.Context) error { ran = append(ran, name); return nil }
	}
	p := newEcho()
	p.register = func(h Host) error {
		h.RegisterService(&echoDesc, p)
		h.OnStart(func(ctx context.Context) error {
			h.Logger().Info("starting")
			_, err := healthpb.NewHealthClient(h.Client()).Check(ctx, &healthpb.HealthCheckRequest{})
			return err
		})
		h.OnStart(add("start"))
		h.OnStop(add("stop 1"))
		h.OnStop(add("stop 2"))
		return nil
	}
	r := startReady(t, p)
	r.stop(waitTime)
	r.stopped()
	require.Equal(t, []string{"start", "stop 2", "stop 1"}, ran)
}

func TestRun_StartFailureStillStops(t *testing.T) {
	stopped := false
	p := newEcho()
	p.register = func(h Host) error {
		h.RegisterService(&echoDesc, p)
		h.OnStart(func(context.Context) error { return errors.New("no database") })
		h.OnStop(func(ctx context.Context) error { stopped = ctx.Err() == nil; return errors.New("no flush") })
		return nil
	}
	r := start(t, p)
	r.registered("1.0.0")
	err := r.fails()
	require.ErrorContains(t, err, "no database")
	require.ErrorContains(t, err, "no flush")
	require.True(t, stopped, "OnStop has not run with a live context")
}

func TestRun_Health(t *testing.T) {
	release := make(chan struct{})
	p := newEcho()
	p.register = func(h Host) error {
		h.RegisterService(&echoDesc, p)
		h.OnStart(func(context.Context) error { <-release; return nil })
		h.OnHealth(func(context.Context) error { return errors.New("disk full") })
		return nil
	}
	r := start(t, p)
	r.registered("1.0.0")
	answer := r.health(7)
	require.Equal(t, pluginv1.HealthState_HEALTH_STATE_NOT_SERVING, answer.GetState())
	require.Equal(t, "starting", answer.GetDetail())
	close(release)
	require.NotNil(t, r.recv().GetReady())
	answer = r.health(8)
	require.Equal(t, pluginv1.HealthState_HEALTH_STATE_NOT_SERVING, answer.GetState())
	require.Contains(t, answer.GetDetail(), "disk full")
}

func TestRun_StopDuringStart(t *testing.T) {
	p := newEcho()
	p.register = func(h Host) error {
		h.RegisterService(&echoDesc, p)
		h.OnStart(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		return nil
	}
	r := start(t, p)
	r.registered("1.0.0")
	r.stop(waitTime)
	r.stopped()
}

func TestRun_StopWaitsForCalls(t *testing.T) {
	release := make(chan struct{})
	p := newEcho()
	p.unary = func(_ context.Context, in string) (string, error) { <-release; return in, nil }
	r := startReady(t, p)
	c := r.call(&pluginv1.Call{Id: 1, Method: unaryMethod, Context: callContext()})
	c.request("last")
	r.stop(waitTime)
	// The answer to a check comes on Connect before Stopped: it has not been sent.
	require.Equal(t, "stopping", r.health(1).GetDetail())
	close(release)
	require.Equal(t, "last", c.response())
	require.Zero(t, c.result().GetCode())
	r.stopped()
}

func TestRun_GracePasses(t *testing.T) {
	p := newEcho()
	release := make(chan struct{})
	defer close(release)
	p.unary = func(context.Context, string) (string, error) { <-release; return "", nil }
	r := startReady(t, p)
	r.call(&pluginv1.Call{Id: 1, Method: unaryMethod, Context: callContext()}).request("")
	r.stop(50 * time.Millisecond)
	require.Error(t, r.fails())
}

func TestRun_HostBreaksProtocol(t *testing.T) {
	call := &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Call{Call: &pluginv1.Call{Id: 1, Method: unaryMethod, Context: callContext()}}}
	registered := &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Registered{Registered: &pluginv1.Registered{ContractVersion: "1.0.0"}}}
	stop := &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Stop{Stop: &pluginv1.Stop{}}}
	block := func(ctx context.Context) error { <-ctx.Done(); return nil }
	for name, tc := range map[string]struct {
		send    []*pluginv1.ConnectResponse
		onStart hook
	}{
		"call before Registered": {send: []*pluginv1.ConnectResponse{call}},
		"empty message":          {send: []*pluginv1.ConnectResponse{registered, {}}},
		"registered twice":       {send: []*pluginv1.ConnectResponse{registered, registered}},
		"call before Ready":      {send: []*pluginv1.ConnectResponse{registered, call}, onStart: block},
	} {
		t.Run(name, func(t *testing.T) {
			p := newEcho()
			p.register = func(h Host) error {
				h.RegisterService(&echoDesc, p)
				if tc.onStart != nil {
					h.OnStart(tc.onStart)
				}
				return nil
			}
			r := start(t, p)
			for _, msg := range tc.send {
				r.send(msg)
			}
			require.ErrorContains(t, r.fails(), "out of order")
		})
	}

	for name, second := range map[string]*pluginv1.ConnectResponse{"stop twice": stop, "call after Stop": call} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			p := newEcho()
			p.unary = func(context.Context, string) (string, error) { <-release; return "", nil }
			r := startReady(t, p)
			r.call(&pluginv1.Call{Id: 9, Method: unaryMethod, Context: callContext()}).request("")
			r.send(stop)
			require.Equal(t, "stopping", r.health(1).GetDetail())
			r.send(second)
			close(release)
			require.ErrorContains(t, r.fails(), "out of order")
		})
	}
}

func TestRun_HostGone(t *testing.T) {
	stopped := false
	entered, canceled := make(chan struct{}), make(chan struct{})
	p := newEcho()
	p.unary = func(ctx context.Context, _ string) (string, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		return "", ctx.Err()
	}
	p.register = func(h Host) error {
		h.RegisterService(&echoDesc, p)
		h.OnStop(func(context.Context) error { stopped = true; return nil })
		return nil
	}
	r := startReady(t, p)
	r.call(&pluginv1.Call{Id: 1, Method: unaryMethod, Context: callContext()}).request("")
	within(t, entered, "handler")
	r.conn.end(status.Error(codes.Unavailable, "crash"))
	require.ErrorContains(t, r.fails(), "without Stop")
	within(t, canceled, "cancellation of the call")
	require.True(t, stopped)
}

func TestRun_ContextEnds(t *testing.T) {
	r := startReady(t, newEcho())
	r.cancel()
	require.ErrorIs(t, r.fails(), context.Canceled)
}

func TestAnswer_CallContext(t *testing.T) {
	deadline := time.Now().Add(time.Hour).UTC()
	p := newEcho()
	p.unary = func(ctx context.Context, in string) (string, error) {
		info, ok := CallInfoFromContext(ctx)
		if d, has := ctx.Deadline(); !ok || !has || !d.Equal(deadline) {
			return "", status.Error(codes.Internal, "the context is not the call's")
		}
		return info.Principal + " " + info.TenantID + " " + info.RequestID + " " + in, nil
	}
	r := startReady(t, p)
	cc := callContext()
	cc.Deadline = timestamppb.New(deadline)
	c := r.call(&pluginv1.Call{Id: 1, Method: unaryMethod, Context: cc})
	c.request("hi")
	require.Equal(t, "alice t1 r1 hi", c.response())
	require.Zero(t, c.result().GetCode())

	_, ok := CallInfoFromContext(t.Context())
	require.False(t, ok)
}

func TestAnswer_Failures(t *testing.T) {
	detailed, err := status.New(codes.NotFound, "no such invoice").WithDetails(&errdetails.ErrorInfo{Reason: "GONE"})
	require.NoError(t, err)
	p := newEcho()
	p.unary = func(_ context.Context, in string) (string, error) {
		if in == "plain" {
			return "", errors.New("plain error")
		}
		return "", detailed.Err()
	}
	p.stream = func(s grpc.ServerStream) error { return s.SetHeader(nil) }
	r := startReady(t, p)
	for name, tc := range map[string]struct {
		method  string
		context *pluginv1.CallContext
		send    func(*hostCall)
		want    codes.Code
		message string
		details int
	}{
		"handler's status":      {unaryMethod, callContext(), func(c *hostCall) { c.request("") }, codes.NotFound, "no such invoice", 1},
		"handler's error":       {unaryMethod, callContext(), func(c *hostCall) { c.request("plain") }, codes.Unknown, "plain error", 0},
		"no request message":    {unaryMethod, callContext(), (*hostCall).endOfRequests, codes.Internal, "no request message", 0},
		"broken message":        {unaryMethod, callContext(), func(c *hostCall) { c.raw([]byte{0xff}) }, codes.Internal, "read request message", 0},
		"unknown method":        {"/com.example.echo.v1.EchoService/None", callContext(), func(*hostCall) {}, codes.Unimplemented, "unknown method", 0},
		"no context":            {unaryMethod, nil, func(*hostCall) {}, codes.Unauthenticated, "no caller", 0},
		"no principal":          {unaryMethod, &pluginv1.CallContext{TenantId: "t1"}, func(*hostCall) {}, codes.Unauthenticated, "no caller", 0},
		"header is not carried": {streamMethod, callContext(), func(*hostCall) {}, codes.Unimplemented, "no headers", 0},
	} {
		t.Run(name, func(t *testing.T) {
			c := r.call(&pluginv1.Call{Id: 1, Method: tc.method, Context: tc.context})
			c.t = t
			tc.send(c)
			result := c.result()
			require.EqualValues(t, tc.want, result.GetCode())
			require.Contains(t, result.GetMessage(), tc.message)
			require.Len(t, result.GetDetails(), tc.details)
		})
	}
}

func TestAnswer_Stream(t *testing.T) {
	p := newEcho()
	p.stream = func(s grpc.ServerStream) error {
		for {
			in := new(wrapperspb.StringValue)
			if err := s.RecvMsg(in); errors.Is(err, io.EOF) {
				return nil
			} else if err != nil {
				return err
			}
			if err := s.SendMsg(wrapperspb.String("re: " + in.GetValue())); err != nil {
				return err
			}
		}
	}
	r := startReady(t, p)
	// Two calls at once, on streams of their own.
	one := r.call(&pluginv1.Call{Id: 1, Method: streamMethod, Context: callContext()})
	two := r.call(&pluginv1.Call{Id: 2, Method: streamMethod, Context: callContext()})
	one.request("a")
	two.request("b")
	require.Equal(t, "re: b", two.response())
	require.Equal(t, "re: a", one.response())
	one.request("c")
	require.Equal(t, "re: c", one.response())
	for _, c := range []*hostCall{one, two} {
		c.endOfRequests()
		require.Zero(t, c.result().GetCode())
	}
	r.stop(waitTime)
	r.stopped()
}

func TestAnswer_HostEndsCall(t *testing.T) {
	for name, end := range map[string]func(*hostCall){
		"cancelled":       func(c *hostCall) { c.stream.end(status.Error(codes.Canceled, "caller gone")) },
		"ended with OK":   func(c *hostCall) { c.stream.end(nil) },
		"message unknown": func(c *hostCall) { require.NoError(c.t, c.stream.S.Send(&pluginv1.AnswerResponse{})) },
		"requests end twice": func(c *hostCall) {
			c.endOfRequests()
			c.endOfRequests()
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := make(chan error, 1)
			p := newEcho()
			p.stream = func(s grpc.ServerStream) error {
				<-s.Context().Done()
				got <- s.Context().Err()
				return s.Context().Err()
			}
			r := startReady(t, p)
			end(r.call(&pluginv1.Call{Id: 1, Method: streamMethod, Context: callContext()}))
			require.ErrorIs(t, within(t, got, "cancellation of the handler"), context.Canceled)
			// The plugin itself goes on, and no call is left to wait for.
			r.stop(waitTime)
			r.stopped()
		})
	}
}

// TestImports_OnlyTheContract keeps the SDK small: a Go plugin that imports it
// pulls in the contract and nothing else of go-qrdb.
func TestImports_OnlyTheContract(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	var ours []string
	for _, path := range strings.Fields(string(out)) {
		if strings.HasPrefix(path, "github.com/jeremyhahn/") {
			ours = append(ours, strings.TrimPrefix(path, "github.com/jeremyhahn/go-qrdb/sdk/go/"))
		}
	}
	require.ElementsMatch(t, []string{"plugin", "plugin/manifest", "proto/plugin/v1"}, ours)
}
