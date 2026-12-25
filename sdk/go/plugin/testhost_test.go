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
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

var alice = CallInfo{Principal: "alice", TenantID: "t1", RequestID: "r1"}

func openTestHost(t *testing.T, config TestHostConfig) *TestHost {
	t.Helper()
	h, err := NewTestHost(config)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, h.Close())
		require.NoFileExists(t, h.Socket())
		require.NoDirExists(t, h.dir)
	})
	return h
}

func waitContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	t.Cleanup(cancel)
	return ctx
}

// runOn runs a Go plugin on h and returns its end.
func runOn(t *testing.T, h *TestHost, p Plugin) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() { result <- run(ctx, p, h.Socket(), slog.New(slog.DiscardHandler)) }()
	return result
}

func unary(ctx context.Context, conn grpc.ClientConnInterface, in string) (string, error) {
	out := new(wrapperspb.StringValue)
	err := conn.Invoke(ctx, unaryMethod, wrapperspb.String(in), out)
	return out.GetValue(), err
}

func TestProtocolTest_GoExecutablePasses(t *testing.T) {
	h := openTestHost(t, TestHostConfig{Manifest: []byte(echoManifest)})
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=1", SocketEnv+"="+h.Socket())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())
	called := false
	err := ProtocolTest{Calls: func(ctx context.Context) error {
		called = true
		out, err := unary(ctx, h.Client(alice), "hello")
		if err == nil && out != "hello" {
			return errors.New("not echoed: " + out)
		}
		return err
	}}.Run(t.Context(), h)
	if err != nil {
		require.NoError(t, errors.Join(err, cmd.Process.Kill(), cmd.Wait()))
	}
	require.NoError(t, cmd.Wait())
	require.Empty(t, stderr.String())
	require.True(t, called)
}

// script is a plugin written against the socket alone. A nil field does what
// the contract asks.
type script struct {
	first   *pluginv1.ConnectRequest
	started func(*scriptRun) // after Registered; sends Ready
	health  func(*pluginv1.Health) *pluginv1.Health
	answer  func(*pluginv1.Call) *pluginv1.Result // nil result: no Result
	accept  func(id uint64) *pluginv1.AnswerRequest
	stop    func(*scriptRun) // after Stop; sends Stopped and closes
}

type scriptRun struct {
	ctx    context.Context
	client pluginv1.PluginServiceClient
	stream pluginv1.PluginService_ConnectClient
}

// send ignores failures: the host's verdict is what the tests look at.
func (r *scriptRun) send(req *pluginv1.ConnectRequest) { _ = r.stream.Send(req) }

var (
	readyMsg   = &pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Ready{Ready: &pluginv1.Ready{}}}
	stoppedMsg = &pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Stopped{Stopped: &pluginv1.Stopped{}}}
)

// play runs the script on h until the host ends Connect, and sends how it
// ended.
func (s script) play(t *testing.T, h *TestHost) <-chan error {
	t.Helper()
	conn, err := grpc.NewClient("unix:"+h.Socket(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	r := &scriptRun{ctx: t.Context(), client: pluginv1.NewPluginServiceClient(conn)}
	r.stream, err = r.client.Connect(r.ctx)
	require.NoError(t, err)
	first := s.first
	if first == nil {
		first = &pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Register{Register: &pluginv1.Register{Manifest: []byte(echoManifest)}}}
	}
	r.send(first)
	result := make(chan error, 1)
	go func() { result <- s.loop(r) }()
	return result
}

func (s script) loop(r *scriptRun) error {
	for {
		resp, err := r.stream.Recv()
		if err != nil {
			return err
		}
		switch msg := resp.GetMessage().(type) {
		case *pluginv1.ConnectResponse_Registered:
			if s.started != nil {
				s.started(r)
			} else {
				r.send(readyMsg)
			}
		case *pluginv1.ConnectResponse_HealthCheck:
			health := &pluginv1.Health{Id: msg.HealthCheck.GetId(), State: pluginv1.HealthState_HEALTH_STATE_SERVING}
			if s.health != nil {
				health = s.health(health)
			}
			if health != nil {
				r.send(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Health{Health: health}})
			}
		case *pluginv1.ConnectResponse_Call:
			s.reply(r, msg.Call)
		case *pluginv1.ConnectResponse_Stop:
			if s.stop != nil {
				s.stop(r)
			} else {
				r.send(stoppedMsg)
				_ = r.stream.CloseSend()
			}
		}
	}
}

func (s script) reply(r *scriptRun, call *pluginv1.Call) {
	result := &pluginv1.Result{Code: int32(codes.Unimplemented)}
	if call.GetContext().GetPrincipal() == "" {
		result.Code = int32(codes.Unauthenticated)
	}
	if s.answer != nil {
		result = s.answer(call)
	}
	answer, err := r.client.Answer(r.ctx)
	if err != nil {
		return
	}
	accept := &pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Accept{Accept: &pluginv1.Accept{CallId: call.GetId()}}}
	if s.accept != nil {
		accept = s.accept(call.GetId())
	}
	_ = answer.Send(accept)
	if result != nil {
		_ = answer.Send(&pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Result{Result: result}})
	}
	_ = answer.CloseSend()
}

func TestProtocolTest_ScriptPasses(t *testing.T) {
	h := openTestHost(t, TestHostConfig{})
	end := script{}.play(t, h)
	require.NoError(t, ProtocolTest{}.Run(t.Context(), h))
	require.ErrorIs(t, within(t, end, "end of Connect"), io.EOF)
}

func TestProtocolTest_NamesTheStep(t *testing.T) {
	always := func(code codes.Code) func(*pluginv1.Call) *pluginv1.Result {
		return func(*pluginv1.Call) *pluginv1.Result { return &pluginv1.Result{Code: int32(code)} }
	}
	state := func(state pluginv1.HealthState) func(*pluginv1.Health) *pluginv1.Health {
		return func(h *pluginv1.Health) *pluginv1.Health { h.State = state; return h }
	}
	const short = 300 * time.Millisecond // for a plugin that never does the step
	for name, tc := range map[string]struct {
		plugin script
		calls  func(context.Context) error
		limit  time.Duration
		step   Step
		want   string
	}{
		"no Register first":   {plugin: script{first: readyMsg}, step: StepRegister, want: "ConnectRequest_Ready out of order"},
		"empty first message": {plugin: script{first: &pluginv1.ConnectRequest{}}, step: StepRegister, want: "nothing the host knows"},
		"skips Ready":         {plugin: script{started: func(*scriptRun) {}}, limit: short, step: StepReady, want: "has not sent Ready"},
		"Stopped for Ready":   {plugin: script{started: func(r *scriptRun) { r.send(stoppedMsg) }}, step: StepReady, want: "ConnectRequest_Stopped out of order"},
		"closes for Ready":    {plugin: script{started: func(r *scriptRun) { _ = r.stream.CloseSend() }}, step: StepReady, want: "without Stopped"},
		"health of another id": {plugin: script{health: func(h *pluginv1.Health) *pluginv1.Health {
			h.Id += 7
			return h
		}}, step: StepHealth, want: "Health for id 8"},
		"health with one id": {plugin: script{health: func(h *pluginv1.Health) *pluginv1.Health {
			h.Id = 1
			return h
		}}, step: StepHealth, want: "Health for id 1"},
		"health not serving": {plugin: script{health: state(pluginv1.HealthState_HEALTH_STATE_NOT_SERVING)}, step: StepHealth, want: "HEALTH_STATE_NOT_SERVING"},
		"health unspecified": {plugin: script{health: state(pluginv1.HealthState_HEALTH_STATE_UNSPECIFIED)}, step: StepHealth, want: "HEALTH_STATE_UNSPECIFIED"},
		"health unknown":     {plugin: script{health: state(99)}, step: StepHealth, want: "99"},
		"health not answered": {plugin: script{health: func(*pluginv1.Health) *pluginv1.Health { return nil }},
			limit: short, step: StepHealth, want: "has not answered the health check"},
		"unknown method served":   {plugin: script{answer: always(codes.OK)}, step: StepCall, want: "want Unimplemented"},
		"caller not looked at":    {plugin: script{answer: always(codes.Unimplemented)}, step: StepCall, want: "want Unauthenticated"},
		"call ended without end":  {plugin: script{answer: func(*pluginv1.Call) *pluginv1.Result { return nil }}, step: StepCall, want: "without Result"},
		"the test's own calls":    {calls: func(context.Context) error { return errors.New("wrong invoice") }, step: StepCall, want: "wrong invoice"},
		"does not stop":           {plugin: script{stop: func(*scriptRun) {}}, limit: short, step: StepStop, want: "has not stopped"},
		"does not close Connect":  {plugin: script{stop: func(r *scriptRun) { r.send(stoppedMsg) }}, limit: short, step: StepStop, want: "has not stopped"},
		"closes without Stopped":  {plugin: script{stop: func(r *scriptRun) { _ = r.stream.CloseSend() }}, step: StepStop, want: "without Stopped"},
		"goes on after Stopped":   {plugin: script{stop: func(r *scriptRun) { r.send(stoppedMsg); r.send(stoppedMsg) }}, step: StepStop, want: "ConnectRequest_Stopped out of order"},
		"registers again at Stop": {plugin: script{stop: func(r *scriptRun) { r.send(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Register{}}) }}, step: StepStop, want: "ConnectRequest_Register out of order"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := openTestHost(t, TestHostConfig{})
			tc.plugin.play(t, h)
			err := ProtocolTest{StepTime: tc.limit, Calls: tc.calls}.Run(t.Context(), h)
			var step *StepError
			require.ErrorAs(t, err, &step)
			require.Equal(t, tc.step, step.Step)
			require.ErrorContains(t, step.Err, tc.want)
		})
	}
}

func TestTestHost_EndsStreamsWithTheContractsCodes(t *testing.T) {
	for name, tc := range map[string]struct {
		plugin script
		want   codes.Code
	}{
		"out of order": {script{first: readyMsg}, codes.FailedPrecondition},
		"unknown":      {script{first: &pluginv1.ConnectRequest{}}, codes.Unimplemented},
		"Ready twice":  {script{started: func(r *scriptRun) { r.send(readyMsg); r.send(readyMsg) }}, codes.FailedPrecondition},
	} {
		t.Run(name, func(t *testing.T) {
			h := openTestHost(t, TestHostConfig{})
			require.Equal(t, tc.want, status.Code(within(t, tc.plugin.play(t, h), "end of Connect")))
			require.ErrorContains(t, h.WaitReady(waitContext(t)), "broke the protocol")
		})
	}

	t.Run("second Connect", func(t *testing.T) {
		h := openTestHost(t, TestHostConfig{})
		script{}.play(t, h)
		require.NoError(t, h.WaitReady(waitContext(t)))
		require.Equal(t, codes.FailedPrecondition, status.Code(within(t, script{}.play(t, h), "end of Connect")))
		require.ErrorContains(t, h.Health(waitContext(t)), "a second Connect")
	})
}

func TestTestHost_Refuses(t *testing.T) {
	inProcess := strings.Replace(echoManifest, "[sandboxed]", "[in-process]\nbuildTags: [plugin_echo]", 1)
	for name, tc := range map[string]struct {
		config   TestHostConfig
		manifest string
		want     error
		detail   string
	}{
		"broken manifest":  {TestHostConfig{}, "apiVersion: plugin.v9", ErrManifest, "plugin.v9"},
		"another manifest": {TestHostConfig{Manifest: []byte(echoManifest + "\n")}, echoManifest, ErrManifest, "not the installed one"},
		"kind":             {TestHostConfig{}, inProcess, ErrManifest, `no kind "sandboxed"`},
		"contract version": {TestHostConfig{ContractVersion: "2.0.0"}, echoManifest, ErrContractVersion, "the host serves 2.0.0"},
	} {
		t.Run(name, func(t *testing.T) {
			h := openTestHost(t, tc.config)
			end := script{first: &pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Register{
				Register: &pluginv1.Register{Manifest: []byte(tc.manifest)},
			}}}.play(t, h)
			err := h.WaitReady(waitContext(t))
			var refused *RefusedError
			require.ErrorAs(t, err, &refused)
			require.ErrorIs(t, err, tc.want)
			require.Contains(t, refused.Detail, tc.detail)
			require.ErrorIs(t, within(t, end, "end of Connect"), io.EOF)
		})
	}

	t.Run("the SDK hears why", func(t *testing.T) {
		h := openTestHost(t, TestHostConfig{ContractVersion: "2.0.0"})
		require.ErrorIs(t, within(t, runOn(t, h, newEcho()), "end of the plugin"), ErrContractVersion)
	})
}

func TestTestHost_Platform(t *testing.T) {
	h := openTestHost(t, TestHostConfig{Platform: func(r grpc.ServiceRegistrar) {
		healthpb.RegisterHealthServer(r, health.NewServer())
	}})
	p := newEcho()
	p.register = func(host Host) error {
		host.RegisterService(&echoDesc, p)
		host.OnStart(func(ctx context.Context) error {
			_, err := healthpb.NewHealthClient(host.Client()).Check(ctx, &healthpb.HealthCheckRequest{})
			return err
		})
		return nil
	}
	end := runOn(t, h, p)
	require.NoError(t, ProtocolTest{}.Run(t.Context(), h))
	require.NoError(t, within(t, end, "end of the plugin"))
}

// readyEcho is a Go plugin on a host, ready for calls.
func readyEcho(t *testing.T, p *echo) (*TestHost, <-chan error) {
	t.Helper()
	h := openTestHost(t, TestHostConfig{})
	end := runOn(t, h, p)
	require.NoError(t, h.WaitReady(waitContext(t)))
	return h, end
}

func TestClient_Unary(t *testing.T) {
	detailed, err := status.New(codes.NotFound, "no such invoice").WithDetails(&errdetails.ErrorInfo{Reason: "GONE"})
	require.NoError(t, err)
	p := newEcho()
	p.unary = func(ctx context.Context, in string) (string, error) {
		if in == "fail" {
			return "", detailed.Err()
		}
		info, _ := CallInfoFromContext(ctx)
		deadline, _ := ctx.Deadline()
		return info.Principal + " " + info.TenantID + " " + info.RequestID + " " + deadline.UTC().Format(time.RFC3339Nano), nil
	}
	h, _ := readyEcho(t, p)
	ctx := waitContext(t)
	out, err := unary(ctx, h.Client(alice), "")
	require.NoError(t, err)
	deadline, _ := ctx.Deadline()
	require.Equal(t, "alice t1 r1 "+deadline.UTC().Format(time.RFC3339Nano), out)

	_, err = unary(ctx, h.Client(alice), "fail")
	require.True(t, proto.Equal(detailed.Proto(), status.Convert(err).Proto()), "got %v", err)

	_, err = unary(ctx, h.Client(CallInfo{}), "")
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestClient_Stream(t *testing.T) {
	p := newEcho()
	p.stream = func(s grpc.ServerStream) error {
		for {
			in := new(wrapperspb.StringValue)
			if err := s.RecvMsg(in); errors.Is(err, io.EOF) {
				return s.SendMsg(wrapperspb.String("bye"))
			} else if err != nil {
				return err
			}
			if err := s.SendMsg(in); err != nil {
				return err
			}
		}
	}
	h, _ := readyEcho(t, p)
	stream, err := h.Client(alice).NewStream(waitContext(t), &echoDesc.Streams[0], streamMethod)
	require.NoError(t, err)
	out := new(wrapperspb.StringValue)
	for _, in := range []string{"a", "b"} {
		require.NoError(t, stream.SendMsg(wrapperspb.String(in)))
		require.NoError(t, stream.RecvMsg(out))
		require.Equal(t, in, out.GetValue())
	}
	require.NoError(t, stream.CloseSend())
	require.Error(t, stream.SendMsg(out), "sent after CloseSend")
	require.NoError(t, stream.RecvMsg(out))
	require.Equal(t, "bye", out.GetValue())
	require.ErrorIs(t, stream.RecvMsg(out), io.EOF)
}

// TestClient_OneResponse covers a method with one response, whose caller is
// told of too few and too many.
func TestClient_OneResponse(t *testing.T) {
	for responses, want := range map[int]string{0: "no response message", 1: "", 2: "second response message"} {
		p := newEcho()
		p.stream = func(s grpc.ServerStream) error {
			for range responses {
				if err := s.SendMsg(wrapperspb.String("x")); err != nil {
					return err
				}
			}
			return nil
		}
		h, _ := readyEcho(t, p)
		err := h.Client(alice).Invoke(waitContext(t), streamMethod, wrapperspb.String(""), new(wrapperspb.StringValue))
		if want == "" {
			require.NoError(t, err)
			continue
		}
		require.Equal(t, codes.Internal, status.Code(err))
		require.ErrorContains(t, err, want)
	}
}

func TestClient_CallerGone(t *testing.T) {
	for name, tc := range map[string]struct {
		context func() (context.Context, context.CancelFunc)
		want    codes.Code
	}{
		"cancelled": {func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, codes.Canceled},
		"deadline": {func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 200*time.Millisecond)
		}, codes.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			entered, gone := make(chan struct{}), make(chan struct{})
			p := newEcho()
			p.unary = func(ctx context.Context, _ string) (string, error) {
				close(entered)
				<-ctx.Done()
				close(gone)
				return "", ctx.Err()
			}
			h, end := readyEcho(t, p)
			ctx, cancel := tc.context()
			defer cancel()
			result := make(chan error, 1)
			go func() { _, err := unary(ctx, h.Client(alice), ""); result <- err }()
			within(t, entered, "handler")
			if tc.want == codes.Canceled {
				cancel()
			}
			require.Equal(t, tc.want, status.Code(within(t, result, "end of the call")))
			within(t, gone, "cancellation of the handler")
			require.NoError(t, h.Stop(waitContext(t), waitTime))
			require.NoError(t, within(t, end, "end of the plugin"))
		})
	}
}

func TestClient_OnlyWhileReady(t *testing.T) {
	h := openTestHost(t, TestHostConfig{})
	call := func() error { _, err := unary(waitContext(t), h.Client(alice), ""); return err }
	require.Equal(t, codes.Unavailable, status.Code(call()))
	require.Error(t, h.Health(waitContext(t)))
	require.ErrorContains(t, h.Stop(waitContext(t), waitTime), "not running")
	end := runOn(t, h, newEcho())
	require.NoError(t, h.WaitReady(waitContext(t)))
	require.NoError(t, call())
	require.NoError(t, h.Stop(waitContext(t), 0))
	require.NoError(t, within(t, end, "end of the plugin"))
	require.ErrorContains(t, call(), "has stopped")
	require.ErrorContains(t, h.Health(waitContext(t)), "has stopped")
	require.ErrorContains(t, h.WaitReady(waitContext(t)), "has stopped")
}

func TestTestHost_StopWaitsForCalls(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	p := newEcho()
	p.unary = func(_ context.Context, in string) (string, error) {
		if in == "last" {
			close(entered)
			<-release
		}
		return in, nil
	}
	h, end := readyEcho(t, p)
	type reply struct {
		out string
		err error
	}
	replies, stopped := make(chan reply, 1), make(chan error, 1)
	go func() { out, err := unary(waitContext(t), h.Client(alice), "last"); replies <- reply{out, err} }()
	within(t, entered, "handler")
	go func() { stopped <- h.Stop(waitContext(t), waitTime) }()
	require.Eventually(t, func() bool {
		_, err := unary(waitContext(t), h.Client(alice), "probe")
		return status.Code(err) == codes.Unavailable
	}, waitTime, time.Millisecond, "a stopping plugin is offered calls")
	require.Empty(t, stopped)
	close(release)
	require.Equal(t, reply{"last", nil}, within(t, replies, "last answer"))
	require.NoError(t, within(t, stopped, "end of Stop"))
	require.NoError(t, within(t, end, "end of the plugin"))
}

func TestTestHost_GracePasses(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	p := newEcho()
	p.unary = func(context.Context, string) (string, error) { close(entered); <-release; return "", nil }
	h, end := readyEcho(t, p)
	result := make(chan error, 1)
	go func() { _, err := unary(waitContext(t), h.Client(alice), ""); result <- err }()
	within(t, entered, "handler")
	// The plugin counts the grace too, so either side can be the one to end it.
	require.Error(t, h.Stop(waitContext(t), 50*time.Millisecond))
	require.Equal(t, codes.Unavailable, status.Code(within(t, result, "end of the call")))
	require.Error(t, within(t, end, "end of the plugin"))
}

func TestTestHost_AnswerFaults(t *testing.T) {
	h := openTestHost(t, TestHostConfig{})
	calls := make(chan uint64, 4)
	run := make(chan *scriptRun, 1)
	script{
		started: func(r *scriptRun) { run <- r; r.send(readyMsg) },
		// The script's own stream is a wrong one, so the call stays offered.
		accept: func(id uint64) *pluginv1.AnswerRequest {
			calls <- id
			return &pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Accept{Accept: &pluginv1.Accept{CallId: id + 100}}}
		},
	}.play(t, h)
	require.NoError(t, h.WaitReady(waitContext(t)))
	r := within(t, run, "start")
	open := func(messages ...*pluginv1.AnswerRequest) pluginv1.PluginService_AnswerClient {
		stream, err := r.client.Answer(r.ctx)
		require.NoError(t, err)
		for _, m := range messages {
			require.NoError(t, stream.Send(m))
		}
		return stream
	}
	code := func(s pluginv1.PluginService_AnswerClient) codes.Code {
		_, err := s.Recv()
		return status.Code(err)
	}
	payload := &pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Payload{}}
	accept := func(id uint64) *pluginv1.AnswerRequest {
		return &pluginv1.AnswerRequest{Message: &pluginv1.AnswerRequest_Accept{Accept: &pluginv1.Accept{CallId: id}}}
	}
	require.Equal(t, codes.FailedPrecondition, code(open(payload)))
	require.Equal(t, codes.Unimplemented, code(open(&pluginv1.AnswerRequest{})))
	require.Equal(t, codes.NotFound, code(open(accept(12345))))

	call, err := h.Client(alice).NewStream(waitContext(t), &echoDesc.Streams[0], streamMethod)
	require.NoError(t, err)
	id := within(t, calls, "Call")
	taken := open(accept(id))
	require.NoError(t, call.SendMsg(wrapperspb.String("x"))) // returns once the call is accepted
	require.Equal(t, codes.NotFound, code(open(accept(id))), "accepted twice")
	_, err = taken.Recv()
	require.NoError(t, err)
	require.NoError(t, taken.Send(accept(id)))
	require.Equal(t, codes.FailedPrecondition, code(taken))
	require.Equal(t, codes.Internal, status.Code(call.RecvMsg(new(wrapperspb.StringValue))))
}

func TestTestHost_CloseEndsThePlugin(t *testing.T) {
	h, err := NewTestHost(TestHostConfig{})
	require.NoError(t, err)
	end := runOn(t, h, newEcho())
	require.NoError(t, h.WaitReady(waitContext(t)))
	require.NoError(t, h.Close())
	require.Error(t, within(t, end, "end of the plugin"))
	require.ErrorContains(t, h.Health(waitContext(t)), "is closed")
}
