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
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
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

// CeremonyAuthMiddlewareAbsentError refuses a tenant service ceremony call on
// a transport with no authorization middleware (a node with auth disabled):
// without it the target's tenant is never checked, so the ceremony fails
// closed.
type CeremonyAuthMiddlewareAbsentError struct {
	// Method is the refused operation.
	Method string
}

// Error returns a human-readable description of the refusal.
func (e *CeremonyAuthMiddlewareAbsentError) Error() string {
	return "embedded: " + e.Method + ": a tenant service ceremony call needs the authorization middleware, and this transport has none"
}

// admit is the one gate every dispatch entry point passes, except the login
// client's (admitLogin): the sealed-window and awaiting-admin-credential gate,
// then the context binder. The returned context is the one the entry point
// hands to the auth middleware and the handler.
func (t *Transport) admit(ctx context.Context, method string) (context.Context, error) {
	if err := t.gate(method); err != nil {
		return ctx, err
	}
	if err := t.ceremonyAdmitAuthorized(ctx, method); err != nil {
		return ctx, t.ceremonyRefused(ctx, method, err)
	}
	bctx, err := t.bind(ctx, method)
	if err != nil {
		return bctx, err
	}
	// The binder can supply the identity the handler uses, so the bound
	// context takes the whole ceremony admission again: the operation
	// set, then the tenant and lifetime re-check (ErrCeremonyCheckMissing
	// when it carries none). A cached tenant service context the binder
	// hands back is therefore refused once its lifetime has passed.
	if err := t.ceremonyAdmitAuthorized(bctx, method); err != nil {
		return ctx, t.ceremonyRefused(bctx, method, err)
	}
	return bctx, nil
}

// admitLogin is the gate the login client's methods pass instead of admit: the
// sealed-window and awaiting-admin-credential gate, then the ceremony admission
// of the caller's context, and not the context binder. The caller of a login is
// by definition not signed in, so it holds no identity for a ContextBinder to
// bind, and each login method decides on what the call itself carries: the
// proof, the bearer or the refresh token. No login method is a tenant service
// ceremony operation, so a context that carries that identity is refused and
// the refusal audited, as admit does.
func (t *Transport) admitLogin(ctx context.Context, method string) error {
	if err := t.gate(method); err != nil {
		return err
	}
	if err := t.ceremonyAdmitAuthorized(ctx, method); err != nil {
		return t.ceremonyRefused(ctx, method, err)
	}
	return nil
}

// ceremonyAdmitAuthorized is ceremonyAdmit, and then, for a tenant service
// ceremony identity, the authorization middleware's presence. The ceremony
// admission checks the operation set and the grant the context carries, but
// the target's tenant is decided by the middleware (authorizeUserTarget,
// authorizeIdentityTenant): a transport without one would authorize every
// target, so a ceremony call fails closed with
// *CeremonyAuthMiddlewareAbsentError instead.
func (t *Transport) ceremonyAdmitAuthorized(ctx context.Context, method string) error {
	if err := ceremonyAdmit(ctx, method); err != nil {
		return err
	}
	if t.authMW == nil && ctx != nil && auth.IsTenantServiceCeremony(auth.IdentityFromContext(ctx)) {
		return &CeremonyAuthMiddlewareAbsentError{Method: method}
	}
	return nil
}

// ceremonyRefused records refusal of method to the tenant service ceremony
// identity ctx carries in the audit trail (principal_kind
// tenant-service-ceremony) and returns refusal, joined with the reason the
// record could not be written when it could not (no audit logger, a failed
// write). A refusal of any other caller is returned as it is.
func (t *Transport) ceremonyRefused(ctx context.Context, method string, refusal error) error {
	if ctx == nil {
		return refusal
	}
	identity := auth.IdentityFromContext(ctx)
	if !auth.IsTenantServiceCeremony(identity) {
		return refusal
	}
	if aerr := t.authMW.AuditCeremonyRefusal(ctx, identity, method, refusal); aerr != nil {
		return errors.Join(refusal, aerr)
	}
	return refusal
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
