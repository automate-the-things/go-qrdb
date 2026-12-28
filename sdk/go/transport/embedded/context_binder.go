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

package embedded

import (
	"context"
)

// ContextBinder binds the caller's identity into the context of one embedded
// call. It returns the context the auth middleware and the handler see, or an
// error that fails the call before anything dispatches.
type ContextBinder func(ctx context.Context) (context.Context, error)

// WithContextBinder installs a binder that runs once before every unary and
// streaming dispatch, ahead of the auth middleware (WithAuthMiddleware). It
// is the in-process counterpart of a network transport's authenticating
// listener: a composer whose caller holds no identity on its context cannot
// reach a handler through it, gated or not. The binder's error is returned
// unchanged. A nil binder makes New fail with *NilContextBinderError. With
// no binder installed the context is passed through untouched.
//
// The login client (Transport.LoginClient) is the one exception: its caller is
// not signed in yet, so the binder does not run for it.
func WithContextBinder(b ContextBinder) Option {
	return func(t *Transport) {
		t.binder = &contextBinder{bind: b}
	}
}

// contextBinder holds the installed ContextBinder. Its address marks a
// context it has bound, so a call one entry point makes through another
// (Request through Put, a database-scoped clone through the shared binder)
// binds once.
type contextBinder struct {
	bind ContextBinder
}

// boundKey is the context key under which bind records the contextBinder
// that bound the context.
type boundKey struct{}

// NilContextBinderError is returned by New when WithContextBinder was given
// a nil binder.
type NilContextBinderError struct{}

// Error returns a human-readable description.
func (e *NilContextBinderError) Error() string {
	return "embedded: context binder must not be nil"
}

// NilBoundContextError refuses a call whose ContextBinder returned a nil
// context and no error.
type NilBoundContextError struct {
	// Method is the refused operation.
	Method string
}

// Error names the refused operation.
func (e *NilBoundContextError) Error() string {
	return "embedded: " + e.Method + ": context binder returned a nil context"
}

// admit is the one gate every dispatch entry point passes, except the login
// client's (admitLogin): the sealed-window and awaiting-admin-credential gate,
// then the context binder. The returned context is the one the entry point
// hands to the auth middleware and the handler.
func (t *Transport) admit(ctx context.Context, method string) (context.Context, error) {
	if err := t.gate(method); err != nil {
		return ctx, err
	}
	return t.bind(ctx, method)
}

// admitLogin is the gate the login client's methods pass instead of admit: the
// sealed-window and awaiting-admin-credential gate alone. The caller of a login
// is by definition not signed in, so it holds no identity for a ContextBinder
// to bind, and each login method decides on what the call itself carries: the
// proof, or the bearer. Nothing a login method does rests on an identity in the
// context.
func (t *Transport) admitLogin(method string) error {
	return t.gate(method)
}

// bind runs the installed ContextBinder on ctx, unless this binder already
// bound it.
func (t *Transport) bind(ctx context.Context, method string) (context.Context, error) {
	b := t.binder
	if b == nil {
		return ctx, nil
	}
	// A nil context carries nothing bound yet; the binder decides it.
	if ctx != nil {
		if bound, _ := ctx.Value(boundKey{}).(*contextBinder); bound == b {
			return ctx, nil
		}
	}
	bctx, err := b.bind(ctx)
	if err != nil {
		return ctx, err
	}
	if bctx == nil {
		return ctx, &NilBoundContextError{Method: method}
	}
	return context.WithValue(bctx, boundKey{}, b), nil
}
