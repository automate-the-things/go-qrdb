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
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/manifest"
	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// cleanupTime is how long the OnStop functions have when the plugin ends
// without the host asking it to.
const cleanupTime = 5 * time.Second

// phase is where the plugin is in its life. Only the loop in serve changes it.
type phase int

const (
	starting phase = iota // registered, OnStart functions running
	serving               // Ready is sent
	stopping              // Stop is received, calls and OnStop functions running
	stopped               // Stopped is sent
)

// session is one run of a plugin on its Connect stream.
type session struct {
	reg    *registration
	client pluginv1.PluginServiceClient
	cancel context.CancelCauseFunc

	stream pluginv1.PluginService_ConnectClient
	sendMu sync.Mutex
	closed bool // under sendMu: our side of stream is closed

	phase   phase
	started chan struct{} // closed when the OnStart functions have returned
	calls   sync.WaitGroup
}

func newSession(reg *registration, conn grpc.ClientConnInterface, cancel context.CancelCauseFunc) *session {
	return &session{
		reg:     reg,
		client:  pluginv1.NewPluginServiceClient(conn),
		cancel:  cancel,
		started: make(chan struct{}),
	}
}

func outOfOrder(what any) error {
	return fmt.Errorf("plugin: the host broke the protocol: %T out of order", what)
}

// run registers the plugin and serves it to its end.
func (s *session) run(ctx context.Context, document []byte, contract manifest.Range) error {
	stream, err := s.client.Connect(ctx)
	if err != nil {
		return fmt.Errorf("plugin: open Connect: %w", err)
	}
	s.stream = stream
	if err := s.send(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Register{
		Register: &pluginv1.Register{Manifest: document},
	}}); err != nil {
		return err
	}
	resp, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("plugin: register with the host: %w", err)
	}
	switch msg := resp.GetMessage().(type) {
	case *pluginv1.ConnectResponse_Refused:
		return refusedError(msg.Refused)
	case *pluginv1.ConnectResponse_Registered:
		if v := msg.Registered.GetContractVersion(); !contract.Contains(v) {
			return &RefusedError{Reason: ErrContractVersion, Detail: fmt.Sprintf("the host serves %q", v)}
		}
	default:
		return outOfOrder(msg)
	}
	return s.serve(ctx)
}

type received struct {
	resp *pluginv1.ConnectResponse
	err  error
}

// serve runs the plugin from Registered on. Whatever ends it, the OnStop
// functions have run or used up their time when it returns.
func (s *session) serve(ctx context.Context) error {
	messages := make(chan received)
	go func() {
		for {
			resp, err := s.stream.Recv()
			select {
			case messages <- received{resp, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	startCtx, cancelStart := context.WithCancel(ctx)
	defer cancelStart()
	startResult := make(chan error, 1)
	go func() {
		defer close(s.started)
		startResult <- runHooks(startCtx, "OnStart", s.reg.start)
	}()

	var stopResult chan error     // set when stopping begins
	var graceOver <-chan struct{} // set with it
	stopCtx, cancelStop := context.WithCancel(context.WithoutCancel(ctx))
	defer func() { cancelStop() }()
	// beginStop starts to stop, with no limit of its own when limit is not
	// positive. An early end, too, runs the functions, so they outlive ctx.
	beginStop := func(limit time.Duration) {
		s.phase = stopping
		cancelStart()
		if limit > 0 {
			stopCtx, cancelStop = context.WithTimeout(stopCtx, limit)
		}
		graceOver = stopCtx.Done()
		stopResult = make(chan error, 1)
		go func() { stopResult <- s.finish(stopCtx) }()
	}

	err := func() error {
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-graceOver:
				return errors.New("plugin: the time the host gave to stop has passed")
			case err := <-startResult:
				startResult = nil
				if s.phase != starting {
					continue // Stop came first and has ended the functions
				}
				if err != nil {
					return err
				}
				s.phase = serving
				if err := s.send(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Ready{Ready: &pluginv1.Ready{}}}); err != nil {
					return err
				}
			case err := <-stopResult:
				stopResult, graceOver = nil, nil
				if err != nil {
					return err
				}
				if err := s.sendStopped(); err != nil {
					return err
				}
				s.phase = stopped
			case m := <-messages:
				if m.err != nil {
					if s.phase == stopped {
						return nil
					}
					if ctx.Err() != nil {
						return context.Cause(ctx) // we ended it, not the host
					}
					return fmt.Errorf("plugin: the host ended the connection without Stop: %w", m.err)
				}
				if stop, err := s.receive(ctx, m.resp); err != nil {
					return err
				} else if stop != nil {
					beginStop(stop.GetGrace().AsDuration())
				}
			}
		}
	}()
	if err == nil {
		return nil
	}

	s.cancel(err) // ends every call
	if s.phase < stopping {
		beginStop(cleanupTime)
	}
	if stopResult != nil {
		select {
		case stopErr := <-stopResult:
			err = errors.Join(err, stopErr)
		case <-graceOver:
		case <-time.After(cleanupTime):
		}
	}
	return err
}

// receive acts on one message of the host. It returns Stop for serve to act on.
func (s *session) receive(ctx context.Context, resp *pluginv1.ConnectResponse) (*pluginv1.Stop, error) {
	switch msg := resp.GetMessage().(type) {
	case *pluginv1.ConnectResponse_HealthCheck:
		s.checkHealth(ctx, msg.HealthCheck.GetId())
		return nil, nil
	case *pluginv1.ConnectResponse_Call:
		if s.phase != serving {
			return nil, outOfOrder(msg)
		}
		s.calls.Go(func() { s.answer(ctx, msg.Call) })
		return nil, nil
	case *pluginv1.ConnectResponse_Stop:
		if s.phase >= stopping {
			return nil, outOfOrder(msg)
		}
		return msg.Stop, nil
	default:
		return nil, outOfOrder(msg)
	}
}

// checkHealth answers one HealthCheck, without holding up the loop while the
// plugin's functions run.
func (s *session) checkHealth(ctx context.Context, id uint64) {
	health := &pluginv1.Health{Id: id, State: pluginv1.HealthState_HEALTH_STATE_NOT_SERVING}
	reply := func() {
		// A failed send means a broken stream, which the loop hears of itself.
		if err := s.send(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Health{Health: health}}); err != nil {
			s.reg.log.Warn("health answer not sent", "error", err)
		}
	}
	switch s.phase {
	case starting:
		health.Detail = "starting"
		reply()
	case serving:
		go func() {
			if err := runHooks(ctx, "OnHealth", s.reg.health); err != nil {
				health.Detail = err.Error()
			} else {
				health.State = pluginv1.HealthState_HEALTH_STATE_SERVING
			}
			reply()
		}()
	default:
		health.Detail = "stopping"
		reply()
	}
}

// finish waits for the OnStart functions and the calls, then runs the OnStop
// functions, which run whatever came before them.
func (s *session) finish(ctx context.Context) error {
	idle := make(chan struct{})
	go func() {
		<-s.started
		s.calls.Wait()
		close(idle)
	}()
	var waitErr error
	select {
	case <-idle:
	case <-ctx.Done():
		waitErr = fmt.Errorf("plugin: calls still running: %w", ctx.Err())
	}
	errs := []error{waitErr}
	for _, f := range slices.Backward(s.reg.stop) {
		errs = append(errs, runHooks(ctx, "OnStop", []hook{f}))
	}
	return errors.Join(errs...)
}

func runHooks(ctx context.Context, name string, hooks []hook) error {
	for _, f := range hooks {
		if err := f(ctx); err != nil {
			return fmt.Errorf("plugin: %s: %w", name, err)
		}
	}
	return nil
}

// send sends one message on Connect. After sendStopped it does nothing.
func (s *session) send(req *pluginv1.ConnectRequest) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.closed {
		return nil
	}
	return s.sendLocked(req)
}

// sendStopped sends Stopped and closes our side of Connect.
func (s *session) sendStopped() error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	s.closed = true
	if err := s.sendLocked(&pluginv1.ConnectRequest{Message: &pluginv1.ConnectRequest_Stopped{Stopped: &pluginv1.Stopped{}}}); err != nil {
		return err
	}
	return s.stream.CloseSend()
}

func (s *session) sendLocked(req *pluginv1.ConnectRequest) error {
	// io.EOF says only that the stream has ended; Recv returns why.
	if err := s.stream.Send(req); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("plugin: send %T: %w", req.GetMessage(), err)
	}
	return nil
}
