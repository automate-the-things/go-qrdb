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
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
)

const heldMethod = "/qrdb.v1.QRDBService/Watch"

// pipeStream is a server stream whose client messages come from in; closing
// in is the client's half-close. A receive with nothing to read reports
// itself on waiting.
type pipeStream struct {
	grpc.ServerStream
	ctx     context.Context
	in      chan struct{}
	waiting chan struct{}

	mu   sync.Mutex
	sent int
}

func newPipeStream(ctx context.Context) *pipeStream {
	return &pipeStream{ctx: ctx, in: make(chan struct{}, 4), waiting: make(chan struct{}, 16)}
}

func (s *pipeStream) Context() context.Context { return s.ctx }

func (s *pipeStream) RecvMsg(any) error {
	select {
	case s.waiting <- struct{}{}:
	default:
	}
	select {
	case _, ok := <-s.in:
		if !ok {
			return io.EOF
		}
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *pipeStream) SendMsg(any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent++
	return nil
}

func (s *pipeStream) sends() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent
}

// heldMiddleware admits identity on every stream and reads services.
func heldMiddleware(identity *auth.Identity, services *authtest.Services) *AuthMiddleware {
	return newTestMiddleware(&mockAuthorizer{},
		WithAuthenticator(&mockAuthenticator{name: "mtls", identity: identity}), WithServiceCredentials(services),
		WithMTLSBindingPolicy(auth.MTLSBindingEnrolled))
}

// openHeld runs handler behind the stream interceptor and reports what the
// call ended with.
func openHeld(m *AuthMiddleware, ss grpc.ServerStream, handler grpc.StreamHandler) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- m.StreamInterceptor()(nil, ss, &grpc.StreamServerInfo{FullMethod: heldMethod}, handler)
	}()
	return done
}

func awaitEnd(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("the stream is still open")
		return nil
	}
}

// awaitReceive waits for the handler of p to be receiving.
func awaitReceive(t *testing.T, p *pipeStream, done <-chan error) {
	t.Helper()
	select {
	case <-p.waiting:
	case err := <-done:
		t.Fatalf("the stream ended before it received: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("the handler never received")
	}
}

// TestHeldStream_NextMessageRefused: the message after the change is refused
// in each direction, and the call ends with the refusal even when the handler
// returns nil.
func TestHeldStream_NextMessageRefused(t *testing.T) {
	readFailed := errors.New("store down")
	directions := map[string]func(grpc.ServerStream, *pipeStream) error{
		"receive": func(s grpc.ServerStream, p *pipeStream) error { p.in <- struct{}{}; return s.RecvMsg(nil) },
		"send":    func(s grpc.ServerStream, _ *pipeStream) error { return s.SendMsg(nil) },
	}
	changes := map[string]struct {
		change func(*authtest.Services)
		code   codes.Code
	}{
		"disabled":   {func(s *authtest.Services) { s.Disable(svcLogin.CredentialID) }, codes.Unauthenticated},
		"unreadable": {func(s *authtest.Services) { s.Fail(readFailed) }, codes.Unavailable},
	}
	for direction, pass := range directions {
		for change, c := range changes {
			t.Run(direction+"/"+change, func(t *testing.T) {
				services := svcServices()
				p := newPipeStream(t.Context())
				var first, second error
				done := openHeld(heldMiddleware(authtest.ServiceIdentity(t, svcLogin), services), p, func(_ any, s grpc.ServerStream) error {
					first = pass(s, p)
					c.change(services)
					second = pass(s, p)
					return nil
				})
				err := awaitEnd(t, done)
				if first != nil {
					t.Fatalf("message before the change = %v", first)
				}
				if second == nil || status.Code(err) != c.code {
					t.Fatalf("message after = %v, call = %v, want both refused %v", second, err, c.code)
				}
				if direction == "send" && p.sends() != 1 {
					t.Fatalf("%d messages sent, want only the one before the change", p.sends())
				}
			})
		}
	}
}

// TestHeldStream_IdleStreamEnds: a stream waiting for its client ends once
// its principal is disabled, while a user's stream and another service's go
// on.
func TestHeldStream_IdleStreamEnds(t *testing.T) {
	other := auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-2", CredentialID: "cred-2", Name: "reports"}
	services := svcServices()
	services.Logins[other.CredentialID] = other
	receive := func(_ any, s grpc.ServerStream) error {
		if err := s.RecvMsg(nil); !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
	goesOn := map[string]*auth.Identity{
		"service": authtest.ServiceIdentity(t, other),
		"user":    {Subject: "alice", TenantID: "acme"},
	}
	type open struct {
		stream *pipeStream
		done   <-chan error
	}
	others := map[string]open{}
	for name, id := range goesOn {
		p := newPipeStream(t.Context())
		others[name] = open{p, openHeld(heldMiddleware(id, services), p, receive)}
		awaitReceive(t, p, others[name].done)
	}
	p := newPipeStream(t.Context())
	done := openHeld(heldMiddleware(authtest.ServiceIdentity(t, svcLogin), services), p, receive)
	awaitReceive(t, p, done)
	services.Disable(svcLogin.CredentialID)
	if err := awaitEnd(t, done); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("idle stream = %v, want Unauthenticated", err)
	}
	for name, o := range others {
		select {
		case err := <-o.done:
			t.Fatalf("%s's stream ended too: %v", name, err)
		default:
		}
		close(o.stream.in)
		if err := awaitEnd(t, o.done); err != nil {
			t.Fatalf("%s's stream = %v", name, err)
		}
	}
}

// TestHeldStream_ClientHangUpIsNoRefusal: a stream its client left ends with
// what the handler returned.
func TestHeldStream_ClientHangUpIsNoRefusal(t *testing.T) {
	ctx, hangUp := context.WithCancel(t.Context())
	p := newPipeStream(ctx)
	done := openHeld(heldMiddleware(authtest.ServiceIdentity(t, svcLogin), svcServices()), p,
		func(_ any, s grpc.ServerStream) error { return s.RecvMsg(nil) })
	awaitReceive(t, p, done)
	hangUp()
	if err := awaitEnd(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("stream = %v, want the client's cancellation", err)
	}
}

// TestHeldStream_RenewsEachLapse: an idle hold is admitted again when each
// admission lapses, and refused by the first that fails.
func TestHeldStream_RenewsEachLapse(t *testing.T) {
	clk := clocktest.New()
	services := svcServices()
	id := authtest.ServiceIdentity(t, svcLogin)
	m := heldMiddleware(id, services)
	ctx, cancel := context.WithTimeout(auth.WithIdentity(t.Context(), id), 20*time.Second)
	defer cancel()
	held := m.holdStream(ctx, clk)
	defer held.Close()
	for range 2 {
		if err := clk.BlockUntil(ctx, 1); err != nil {
			t.Fatalf("no lapse is timed: %v", err)
		}
		if err := held.Refused(); err != nil {
			t.Fatalf("Refused = %v before the change", err)
		}
		clk.Advance(TenantStatusTTL)
	}
	if err := clk.BlockUntil(ctx, 1); err != nil {
		t.Fatalf("no lapse is timed: %v", err)
	}
	services.Disable(svcLogin.CredentialID)
	clk.Advance(TenantStatusTTL)
	select {
	case <-held.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the lapsed hold is still open")
	}
	for name, err := range map[string]error{"Refused": held.Refused(), "Admit": held.Admit(), "cause": context.Cause(held.Context(ctx))} {
		if !errors.Is(err, auth.ErrServiceLoginRefused) {
			t.Errorf("%s = %v, want the login refusal", name, err)
		}
	}
	if got := context.Cause(held.Context(ctx)).Error(); got != held.Refused().Error() {
		t.Errorf("cause reads %q, want the refusal", got)
	}
}

// TestHeldStream_OthersAreNotHeld: a stream of no service has no hold, and
// no hold admits.
func TestHeldStream_OthersAreNotHeld(t *testing.T) {
	m := heldMiddleware(nil, svcServices())
	ctx := auth.WithIdentity(t.Context(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	held := m.HoldStream(ctx)
	defer held.Close()
	if held != nil || held.Admit() != nil || held.Refused() != nil || held.Done() != nil || held.Context(ctx) != ctx {
		t.Fatal("a user's stream is held")
	}
	if (*AuthMiddleware)(nil).HoldStream(ctx) != nil {
		t.Fatal("no middleware holds a stream")
	}
}
