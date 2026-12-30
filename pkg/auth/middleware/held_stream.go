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

package middleware

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/clock"
)

// HeldStream keeps a stream open for a service principal (auth.ServiceHeld)
// only while the principal is admitted: each message is admitted by Admit,
// and a stream that carries none is admitted again each time its admission
// lapses (AdmitStream). The first refusal ends it.
type HeldStream struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	admit  func() (time.Duration, error)
	done   chan struct{}
}

// HoldStream returns the hold on a stream opened in ctx, which the caller
// closes when the stream ends, and nil when the identity in ctx is no
// service's: such a stream is admitted when it opens and not again. Every
// method of a nil *HeldStream admits.
func (m *AuthMiddleware) HoldStream(ctx context.Context) *HeldStream {
	return m.holdStream(ctx, clock.Real())
}

// holdStream is HoldStream timing the lapses on clk.
func (m *AuthMiddleware) holdStream(ctx context.Context, clk clock.Clock) *HeldStream {
	identity := auth.IdentityFromContext(ctx)
	if m == nil || !auth.ServiceHeld(identity) {
		return nil
	}
	// A client that hung up is no verdict on the principal.
	check := context.WithoutCancel(ctx)
	h := &HeldStream{done: make(chan struct{})}
	h.ctx, h.cancel = context.WithCancelCause(ctx)
	h.admit = func() (time.Duration, error) { return m.AdmitStream(check, identity) }
	go h.renew(clk)
	return h
}

// renew admits the stream again each time its admission lapses, until it is
// refused or the stream ends.
func (h *HeldStream) renew(clk clock.Clock) {
	defer close(h.done)
	holds, err := h.admit()
	if err != nil {
		h.cancel(&streamRefusedError{err: err})
		return
	}
	lapse := clk.NewTimer(holds)
	defer lapse.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-lapse.C():
			if holds, err = h.admit(); err != nil {
				h.cancel(&streamRefusedError{err: err})
				return
			}
			lapse.Reset(holds)
		}
	}
}

// Context returns the context the stream's handler runs in: ctx, canceled
// once the stream is refused.
func (h *HeldStream) Context(ctx context.Context) context.Context {
	if h == nil {
		return ctx
	}
	return h.ctx
}

// Admit admits one message of the stream. A refusal ends the stream.
func (h *HeldStream) Admit() error {
	if h == nil {
		return nil
	}
	if err := h.Refused(); err != nil {
		return err
	}
	if _, err := h.admit(); err != nil {
		h.cancel(&streamRefusedError{err: err})
		return err
	}
	return nil
}

// Done is closed once the stream is refused or ends; it is nil on a nil hold.
func (h *HeldStream) Done() <-chan struct{} {
	if h == nil {
		return nil
	}
	return h.ctx.Done()
}

// Refused returns the refusal that ended the stream, or nil.
func (h *HeldStream) Refused() error {
	if h == nil {
		return nil
	}
	var refused *streamRefusedError
	if errors.As(context.Cause(h.ctx), &refused) {
		return refused.err
	}
	return nil
}

// Close releases the hold and waits for its renewal to end.
func (h *HeldStream) Close() {
	if h == nil {
		return
	}
	h.cancel(nil)
	<-h.done
}

// streamRefusedError is the cancellation cause of a refused stream, telling
// it from one the stream's own context ended.
type streamRefusedError struct{ err error }

func (e *streamRefusedError) Error() string { return e.err.Error() }

// Unwrap returns the refusal.
func (e *streamRefusedError) Unwrap() error { return e.err }

// heldServerStream admits every message of a gRPC stream through its hold.
type heldServerStream struct {
	wrappedStream
	held *HeldStream
}

// RecvMsg receives the next client message, and answers the refusal as soon
// as the stream is refused. A receive still pending then is released when the
// handler returns.
func (s *heldServerStream) RecvMsg(m any) error {
	got := make(chan error, 1)
	go func() { got <- s.ServerStream.RecvMsg(m) }()
	select {
	case err := <-got:
		if err != nil {
			return err
		}
		return mapHeld(s.held.Admit())
	case <-s.held.Done():
		if err := s.held.Refused(); err != nil {
			return mapGRPCAuthError(err)
		}
		return <-got
	}
}

// SendMsg admits m before it is sent.
func (s *heldServerStream) SendMsg(m any) error {
	if err := s.held.Admit(); err != nil {
		return mapGRPCAuthError(err)
	}
	return s.ServerStream.SendMsg(m)
}

// mapHeld is mapGRPCAuthError for an admission that may have passed.
func mapHeld(err error) error {
	if err == nil {
		return nil
	}
	return mapGRPCAuthError(err)
}

// ServeHeld runs handler over ss under the hold of the identity its context
// carries (HoldStream). A stream its hold refused ends with that refusal, as
// a gRPC status, whatever the handler returned.
func (m *AuthMiddleware) ServeHeld(srv any, ss grpc.ServerStream, handler grpc.StreamHandler) error {
	held := m.HoldStream(ss.Context())
	if held == nil {
		return handler(srv, ss)
	}
	defer held.Close()
	err := handler(srv, &heldServerStream{wrappedStream: wrappedStream{ServerStream: ss, ctx: held.Context(ss.Context())}, held: held})
	if refused := held.Refused(); refused != nil {
		return mapGRPCAuthError(refused)
	}
	return err
}
