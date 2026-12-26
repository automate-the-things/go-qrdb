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

package plugin

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Step is a step of the protocol test.
type Step string

// The steps, in the order TestProtocol takes them.
const (
	StepRegister Step = "register"
	StepReady    Step = "ready"
	StepHealth   Step = "health"
	StepCall     Step = "call"
	StepStop     Step = "stop"
)

// StepError reports the step at which a plugin fails the protocol test.
type StepError struct {
	Step Step
	Err  error
}

func (e *StepError) Error() string { return fmt.Sprintf("protocol test: %s: %v", e.Step, e.Err) }

// Unwrap returns Err.
func (e *StepError) Unwrap() error { return e.Err }

// ProtocolTest is the test every plugin that runs as its own executable
// passes, whatever it is written in.
type ProtocolTest struct {
	// StepTime is how long the plugin has for each step. Zero is 10 seconds.
	StepTime time.Duration
	// Calls makes calls of the plugin's own services. It is part of the step
	// StepCall, and nil makes none. Get a connection from TestHost.Client.
	Calls func(context.Context) error
}

// Run takes a plugin that was started on h, and that no test has used, from
// registration to its stop. The plugin registers, reports ready, says at each
// health check that it is serving, refuses a method it does not have with
// UNIMPLEMENTED and a call without a caller with UNAUTHENTICATED, and stops.
// The error of a plugin that does not is a *StepError.
//
// Run knows the plugin by its socket alone, so whether the process then exits
// well is for the caller to check.
func (p ProtocolTest) Run(ctx context.Context, h *TestHost) error {
	limit := p.StepTime
	if limit <= 0 {
		limit = 10 * time.Second
	}
	for _, step := range []struct {
		name Step
		run  func(context.Context) error
	}{
		{StepRegister, func(ctx context.Context) error { return h.wait(ctx, h.registered, "Register") }},
		{StepReady, func(ctx context.Context) error { return h.wait(ctx, h.ready, "Ready") }},
		{StepHealth, h.Health},
		{StepHealth, h.Health}, // a second check has an id of its own
		{StepCall, h.checkRefusals},
		{StepCall, p.Calls},
		{StepHealth, h.Health}, // calls leave the plugin serving
		{StepStop, func(ctx context.Context) error { return h.Stop(ctx, limit) }},
	} {
		if step.run == nil {
			continue
		}
		stepCtx, cancel := context.WithTimeout(ctx, limit)
		err := step.run(stepCtx)
		cancel()
		if err != nil {
			return &StepError{Step: step.name, Err: err}
		}
	}
	return nil
}

// checkRefusals makes the calls every plugin refuses, whatever it serves.
func (h *TestHost) checkRefusals(ctx context.Context) error {
	h.mu.Lock()
	service := h.manifest.ID + ".v1.NoService"
	if len(h.manifest.Services) > 0 {
		service = h.manifest.Services[0].Name
	}
	h.mu.Unlock()
	method := "/" + service + "/ProtocolTestNoSuchMethod"
	for _, tc := range []struct {
		what   string
		caller CallInfo
		want   codes.Code
	}{
		{"a call of a method the plugin does not have", CallInfo{Principal: "protocol-test", TenantID: "protocol-test", RequestID: "protocol-test-1"}, codes.Unimplemented},
		{"a call that names no caller", CallInfo{TenantID: "protocol-test", RequestID: "protocol-test-2"}, codes.Unauthenticated},
	} {
		err := h.Client(tc.caller).Invoke(ctx, method, &emptypb.Empty{}, &emptypb.Empty{})
		if got := status.Code(err); got != tc.want {
			return fmt.Errorf("plugin: %s ends with %v %q, want %v", tc.what, got, status.Convert(err).Message(), tc.want)
		}
	}
	return nil
}
