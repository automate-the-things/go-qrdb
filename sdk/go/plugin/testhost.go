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
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/manifest"
	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// TestHostConfig says what a TestHost is to a plugin. The zero value takes any
// plugin whose manifest is valid.
type TestHostConfig struct {
	// Manifest is the installed plugin.yaml. A plugin that registers with
	// another is refused. Empty takes every manifest.
	Manifest []byte
	// ContractVersion is the version the host serves. Empty is
	// ContractVersion, the constant.
	ContractVersion string
	// Platform registers what stands for the platform's API, which the plugin
	// calls on its socket. The plugin is its only client.
	Platform func(grpc.ServiceRegistrar)
}

// TestHost is a host for the tests of a plugin, in any language: it speaks
// plugin.v1 on a local socket and knows the plugin only by what comes over it.
// It serves one run of one plugin, which the test starts with the environment
// variable SocketEnv set to Socket.
//
// It authorizes nothing, and it does not look at what the manifest requires.
// It is no host for production.
type TestHost struct {
	config TestHostConfig
	dir    string
	server *grpc.Server
	served chan error

	registered chan struct{} // closed when Registered is sent
	ready      chan struct{} // closed when Ready is received
	ended      chan struct{} // closed when the run is over

	sendMu sync.Mutex // orders what is sent on stream; taken before mu

	mu       sync.Mutex
	stream   pluginv1.PluginService_ConnectServer
	manifest *manifest.Manifest // set before registered is closed
	stopping bool
	endErr   error // why the run is over; nil after a proper stop
	lastID   uint64
	checks   map[uint64]chan *pluginv1.Health // health checks without an answer
	offered  map[uint64]*testCall             // calls without an Accept
	open     map[*testCall]struct{}           // calls without an end
}

// NewTestHost makes a socket and serves it. Close it when the test is over.
func NewTestHost(config TestHostConfig) (*TestHost, error) {
	if config.ContractVersion == "" {
		config.ContractVersion = ContractVersion
	}
	dir, err := os.MkdirTemp("", "plugin")
	if err != nil {
		return nil, fmt.Errorf("plugin: make the socket's directory: %w", err)
	}
	h := &TestHost{
		config:     config,
		dir:        dir,
		server:     grpc.NewServer(grpc.MaxRecvMsgSize(math.MaxInt32)),
		served:     make(chan error, 1),
		registered: make(chan struct{}),
		ready:      make(chan struct{}),
		ended:      make(chan struct{}),
		checks:     map[uint64]chan *pluginv1.Health{},
		offered:    map[uint64]*testCall{},
		open:       map[*testCall]struct{}{},
	}
	listener, err := net.Listen("unix", h.Socket())
	if err != nil {
		return nil, errors.Join(fmt.Errorf("plugin: make the socket: %w", err), os.RemoveAll(dir))
	}
	pluginv1.RegisterPluginServiceServer(h.server, &testHostServer{host: h})
	if config.Platform != nil {
		config.Platform(h.server)
	}
	go func() { h.served <- h.server.Serve(listener) }()
	return h, nil
}

// Socket is the path of the plugin's socket.
func (h *TestHost) Socket() string { return filepath.Join(h.dir, "plugin.sock") }

// Close ends whatever still runs and removes the socket. It is called once.
func (h *TestHost) Close() error {
	h.end(errors.New("plugin: the test host is closed"))
	h.server.Stop()
	err := <-h.served
	if errors.Is(err, grpc.ErrServerStopped) { // closed before it served
		err = nil
	}
	return errors.Join(err, os.RemoveAll(h.dir))
}

// WaitReady waits until the plugin can take calls. When the host has refused
// the plugin, the error is a *RefusedError.
func (h *TestHost) WaitReady(ctx context.Context) error {
	err := h.wait(ctx, h.ready, "Ready")
	if err == nil && isClosed(h.ended) {
		return h.over()
	}
	return err
}

// wait waits for the plugin to have sent message, which closes c. A message
// that came counts even when the run is over since, so that the protocol test
// names the step that failed and not the one before it.
func (h *TestHost) wait(ctx context.Context, c <-chan struct{}, message string) error {
	select {
	case <-h.ended:
		if isClosed(c) {
			return nil
		}
		return h.over()
	case <-c:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("plugin: the plugin has not sent %s: %w", message, context.Cause(ctx))
	}
}

// Health asks the plugin how it is. It returns nil only for a plugin that
// says it is serving.
func (h *TestHost) Health(ctx context.Context) error {
	answer := make(chan *pluginv1.Health, 1)
	if err := h.send(func() (*pluginv1.ConnectResponse, error) {
		if !isClosed(h.registered) {
			return nil, errors.New("plugin: the plugin is not registered")
		}
		h.lastID++
		h.checks[h.lastID] = answer
		return &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_HealthCheck{
			HealthCheck: &pluginv1.HealthCheck{Id: h.lastID},
		}}, nil
	}); err != nil {
		return err
	}
	var health *pluginv1.Health
	select {
	case health = <-answer:
	case <-h.ended:
		select {
		case health = <-answer: // it came before the end
		default:
			return h.over()
		}
	case <-ctx.Done():
		return fmt.Errorf("plugin: the plugin has not answered the health check: %w", context.Cause(ctx))
	}
	if health.GetState() != pluginv1.HealthState_HEALTH_STATE_SERVING {
		return fmt.Errorf("plugin: the plugin is not serving: %v: %s", health.GetState(), health.GetDetail())
	}
	return nil
}

// Stop asks the plugin to stop and waits until it has: it has finished its
// calls, sent Stopped and closed Connect. When grace or ctx ends first, Stop
// ends the connection and returns an error. A grace that is not positive sets
// no limit.
func (h *TestHost) Stop(ctx context.Context, grace time.Duration) error {
	if err := h.send(func() (*pluginv1.ConnectResponse, error) {
		if !isClosed(h.registered) || h.stopping {
			return nil, errors.New("plugin: the plugin is not running")
		}
		h.stopping = true
		return &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Stop{
			Stop: &pluginv1.Stop{Grace: durationpb.New(grace)},
		}}, nil
	}); err != nil {
		return err
	}
	if grace > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, grace)
		defer cancel()
	}
	select {
	case <-h.ended:
	case <-ctx.Done():
		h.end(fmt.Errorf("plugin: the plugin has not stopped: %w", context.Cause(ctx)))
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.endErr
}

// send sends the message next returns. next runs under mu, so what it checks
// still holds when the message goes out.
func (h *TestHost) send(next func() (*pluginv1.ConnectResponse, error)) error {
	h.sendMu.Lock()
	defer h.sendMu.Unlock()
	if isClosed(h.ended) {
		return h.over()
	}
	h.mu.Lock()
	resp, err := next()
	stream := h.stream
	h.mu.Unlock()
	if err != nil {
		return err
	}
	if err := stream.Send(resp); err != nil {
		return fmt.Errorf("plugin: send %T: %w", resp.GetMessage(), err)
	}
	return nil
}

// end ends the run and every open call. Only the first end counts.
func (h *TestHost) end(err error) {
	h.mu.Lock()
	if isClosed(h.ended) {
		h.mu.Unlock()
		return
	}
	h.endErr = err
	close(h.ended)
	open := h.openCalls()
	h.mu.Unlock()
	gone := status.Error(codes.Unavailable, "the plugin's connection has ended")
	for _, c := range open {
		c.finish(gone, gone)
	}
}

// openCalls is the calls without an end. The caller holds mu.
func (h *TestHost) openCalls() []*testCall {
	open := make([]*testCall, 0, len(h.open))
	for c := range h.open {
		open = append(open, c)
	}
	return open
}

// over is the error of everything asked of a run that has ended.
func (h *TestHost) over() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.endErr == nil {
		return errors.New("plugin: the plugin has stopped")
	}
	return h.endErr
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// fault is a break of the protocol by the plugin, with the code the contract
// ends the stream with.
type fault struct {
	code codes.Code
	text string
}

func (f *fault) Error() string              { return "plugin: the plugin broke the protocol: " + f.text }
func (f *fault) GRPCStatus() *status.Status { return status.New(f.code, f.text) }

// unexpected is the fault of a message whose oneof holds message.
func unexpected(message any) error {
	if message == nil {
		return &fault{codes.Unimplemented, "a message holds nothing the host knows"}
	}
	return &fault{codes.FailedPrecondition, fmt.Sprintf("%T out of order", message)}
}

// testHostServer is a TestHost as the plugin sees it on the socket.
type testHostServer struct {
	pluginv1.UnimplementedPluginServiceServer
	host *TestHost
}

func (s *testHostServer) Connect(stream pluginv1.PluginService_ConnectServer) error {
	return s.host.connect(stream)
}

func (s *testHostServer) Answer(stream pluginv1.PluginService_AnswerServer) error {
	return s.host.answer(stream)
}

func (h *TestHost) connect(stream pluginv1.PluginService_ConnectServer) error {
	h.mu.Lock()
	second := h.stream != nil
	if !second {
		h.stream = stream
	}
	h.mu.Unlock()
	if second {
		err := &fault{codes.FailedPrecondition, "a second Connect"}
		h.end(err)
		return err
	}
	talk := make(chan error, 1)
	go func() { talk <- h.talk(stream) }()
	select {
	case err := <-talk:
		h.end(err)
	case <-h.ended:
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if refused := (*RefusedError)(nil); errors.As(h.endErr, &refused) {
		return nil // Refused has said it
	}
	return h.endErr
}

// talk reads Connect to its end. It returns nil after a proper stop.
func (h *TestHost) talk(stream pluginv1.PluginService_ConnectServer) error {
	req, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("plugin: the plugin ended Connect before Register: %w", err)
	}
	register, ok := req.GetMessage().(*pluginv1.ConnectRequest_Register)
	if !ok {
		return unexpected(req.GetMessage())
	}
	if err := h.register(register.Register.GetManifest()); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("plugin: the plugin ended Connect without Stopped: %w", err)
		}
		switch msg := req.GetMessage().(type) {
		case *pluginv1.ConnectRequest_Ready:
			if isClosed(h.ready) {
				return unexpected(msg)
			}
			close(h.ready)
		case *pluginv1.ConnectRequest_Health:
			h.mu.Lock()
			answer, ok := h.checks[msg.Health.GetId()]
			delete(h.checks, msg.Health.GetId())
			h.mu.Unlock()
			if !ok {
				return &fault{codes.FailedPrecondition, fmt.Sprintf("Health for id %d, which no health check without an answer has", msg.Health.GetId())}
			}
			answer <- msg.Health
		case *pluginv1.ConnectRequest_Stopped:
			h.mu.Lock()
			stopping, open := h.stopping, h.openCalls()
			h.mu.Unlock()
			if !stopping {
				return unexpected(msg)
			}
			return h.drain(stream, open)
		default:
			return unexpected(msg)
		}
	}
}

// register answers Register.
func (h *TestHost) register(document []byte) error {
	m, reason, refused := h.check(document)
	resp := &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Registered{
		Registered: &pluginv1.Registered{ContractVersion: h.config.ContractVersion},
	}}
	if refused != nil {
		resp = &pluginv1.ConnectResponse{Message: &pluginv1.ConnectResponse_Refused{
			Refused: &pluginv1.Refused{Reason: reason, Detail: refused.Detail},
		}}
	}
	if err := h.send(func() (*pluginv1.ConnectResponse, error) {
		h.manifest = m
		return resp, nil
	}); err != nil {
		return err
	}
	if refused != nil {
		return refused
	}
	close(h.registered)
	return nil
}

// check decides whether the host takes a plugin with this manifest.
func (h *TestHost) check(document []byte) (*manifest.Manifest, pluginv1.Refusal, *RefusedError) {
	bad := func(detail string) (*manifest.Manifest, pluginv1.Refusal, *RefusedError) {
		return nil, pluginv1.Refusal_REFUSAL_MANIFEST, &RefusedError{Reason: ErrManifest, Detail: detail}
	}
	m, err := manifest.Parse(document)
	if err != nil {
		return bad(err.Error())
	}
	if len(h.config.Manifest) > 0 && !bytes.Equal(document, h.config.Manifest) {
		return bad("it is not the installed one")
	}
	if !slices.Contains(m.Kinds, manifest.KindSandboxed) {
		return bad(fmt.Sprintf("it has no kind %q", manifest.KindSandboxed))
	}
	contract, err := manifest.ParseRange(m.Contract)
	if err != nil {
		return bad(err.Error())
	}
	if !contract.Contains(h.config.ContractVersion) {
		return nil, pluginv1.Refusal_REFUSAL_CONTRACT_VERSION, &RefusedError{
			Reason: ErrContractVersion,
			Detail: fmt.Sprintf("the host serves %s, the manifest wants %s", h.config.ContractVersion, m.Contract),
		}
	}
	return m, pluginv1.Refusal_REFUSAL_UNSPECIFIED, nil
}

// drain waits, after Stopped, for the plugin to close Connect and for the
// results of its last calls, which come on other streams and can be read later
// than Stopped. Stop bounds the wait.
func (h *TestHost) drain(stream pluginv1.PluginService_ConnectServer, open []*testCall) error {
	if req, err := stream.Recv(); err == nil {
		return unexpected(req.GetMessage())
	}
	for _, c := range open {
		select {
		case <-c.done:
		case <-stream.Context().Done(): // the plugin has gone; end fails the call
			return nil
		}
	}
	return nil
}
