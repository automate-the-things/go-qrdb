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

package rest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface check.
var _ transport.InvitationClient = (*Transport)(nil)

// InviteUser issues a one-time enrolment token for a pending account of the
// caller's own tenant, via POST /users/invite. req's JSON tags already match
// the server's wire contract, so it is marshaled directly with no
// transport-specific wire type.
func (t *Transport) InviteUser(ctx context.Context, req *transport.InviteUserRequest) (*transport.Invitation, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var inv transport.Invitation
	if err := t.postJSONDecode(ctx, "InviteUser", "/users/invite", req, &inv); err != nil {
		return nil, err
	}
	return &inv, nil
}

// RedeemInvitation redeems a one-time token via the PUBLIC
// POST /invitations/redeem, binding a certificate over the redeemer's own
// key to the invited account. It builds its own HTTP client when none
// exists yet rather than requiring Connect first (see
// transport.InvitationClient): the redeemer holds no credential to connect
// with, and this is the one call a transport serves to an unconnected
// caller.
func (t *Transport) RedeemInvitation(ctx context.Context, req *transport.RedeemInvitationRequest) (*transport.EnrolledCert, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := t.ensureClient(); err != nil {
		return nil, err
	}

	var enrolled transport.EnrolledCert
	if err := t.postJSONDecode(ctx, "RedeemInvitation", "/invitations/redeem", req, &enrolled); err != nil {
		return nil, err
	}
	return &enrolled, nil
}

// Register asks for a new account in an open tenant via the PUBLIC
// POST /v1/registrations; it needs no credential.
func (t *Transport) Register(ctx context.Context, req *transport.RegisterRequest) (*transport.RegisterResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "Register", Err: &transport.NilRequestError{}}
	}
	if err := t.ensureClient(); err != nil {
		return nil, err
	}

	var out transport.RegisterResult
	if err := t.postJSONDecode(ctx, "Register", "/v1/registrations", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// BeginRedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) BeginRedeemInvitationWithFactor(context.Context, *transport.BeginRedeemInvitationFactorRequest) (*transport.EnrollmentChallenge, error) {
	return nil, transport.RefuseEmbeddedOnly("rest", transport.OpBeginRedeemInvitationWithFactor)
}

// RedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) RedeemInvitationWithFactor(context.Context, *transport.RedeemInvitationFactorRequest) (*transport.AuthFactorAddResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("rest", transport.OpRedeemInvitationWithFactor)
}
