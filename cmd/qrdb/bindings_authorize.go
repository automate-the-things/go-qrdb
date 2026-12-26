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

package main

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// AuthorizeIdentity names the identity an Authorize question is about. It
// matches the TypeScript SDK's AuthorizeIdentity wire shape.
type AuthorizeIdentity struct {
	Subject  string   `json:"subject"`
	TenantID string   `json:"tenant_id"`
	Roles    []string `json:"roles,omitempty"`
}

// AuthorizeInput is the desktop form of an Authorize question: may the
// identity perform the action on the resource? It matches the TypeScript
// SDK's AuthorizeRequest wire shape. A nil Identity asks about the caller;
// the Go RBAC client refuses that with its InvalidIdentityError.
type AuthorizeInput struct {
	Identity *AuthorizeIdentity `json:"identity,omitempty"`
	Resource string             `json:"resource"`
	Action   string             `json:"action"`
}

// Authorize asks the server whether the identity may perform the action
// on the resource. A denial is a decision (Allowed false with the server's
// reason), not an error; a refused question is returned as an error.
func (b *RoleBinding) Authorize(req *AuthorizeInput) (*transport.AuthorizeDecision, error) {
	b.logger.Debug("Authorize called")
	if req == nil {
		req = &AuthorizeInput{}
	}
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Authorize failed", "error", err)
		return nil, err
	}
	rc := cl.RBAC()
	if rc == nil {
		return nil, &RBACClientUnavailableError{}
	}
	var identity *transport.Identity
	if req.Identity != nil {
		identity = &transport.Identity{
			Subject:  req.Identity.Subject,
			TenantID: req.Identity.TenantID,
			Roles:    req.Identity.Roles,
		}
	}
	decision, err := authorizeDecision(rc.Authorize(context.Background(), identity, req.Resource, req.Action))
	if err != nil {
		b.logger.Error("Authorize failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Authorize completed", "allowed", decision.Allowed)
	return decision, nil
}

// authorizeDecision maps the RBAC client's Authorize result to a decision:
// nil is allowed, a typed denial is denied with its reason, and any other
// error means the question itself was refused.
func authorizeDecision(err error) (*transport.AuthorizeDecision, error) {
	if err == nil {
		return &transport.AuthorizeDecision{Allowed: true}, nil
	}
	var denied *transport.AuthorizationDeniedError
	if errors.As(err, &denied) {
		return &transport.AuthorizeDecision{Allowed: false, Reason: denied.Reason}, nil
	}
	if errors.Is(err, transport.ErrAuthorizationDenied) {
		return &transport.AuthorizeDecision{Allowed: false, Reason: err.Error()}, nil
	}
	return nil, err
}
