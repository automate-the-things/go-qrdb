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

package main

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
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
	if errors.Is(err, auth.ErrUnauthorized) {
		return &transport.AuthorizeDecision{Allowed: false, Reason: err.Error()}, nil
	}
	return nil, err
}
