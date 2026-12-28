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

package quic

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface check.
var _ transport.InvitationClient = (*Transport)(nil)

// QUIC frame methods for invitation self-enrolment. These are the client's
// own copy of the wire contract pkg/api/quic/handlers_invitations.go
// declares server-side; the SDK does not import the server package.
const (
	methodUserInvite       = "user.Invite"
	methodRedeemInvitation = "invitation.Redeem"
)

// InviteUser issues a one-time enrolment token for a pending account of the
// caller's own tenant, via the QUIC user.Invite method.
func (t *Transport) InviteUser(ctx context.Context, req *transport.InviteUserRequest) (*transport.Invitation, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return nil, &transport.RequestError{Method: "InviteUser", Err: &MarshalError{Err: err}}
	}

	data, err := t.call(ctx, methodUserInvite, payload)
	if err != nil {
		return nil, err
	}

	var inv transport.Invitation
	if err := json.Unmarshal(data, &inv); err != nil {
		return nil, &transport.RequestError{Method: "InviteUser", Err: &UnmarshalError{Err: err}}
	}
	return &inv, nil
}

// RedeemInvitation redeems a one-time token via the PUBLIC invitation.Redeem
// frame method, a no-login verb (pkg/api/publicverbs). It dials its own
// connection when none exists yet rather than requiring Connect first (see
// transport.InvitationClient): the redeemer holds no credential and needs
// no health round trip before it redeems.
func (t *Transport) RedeemInvitation(ctx context.Context, req *transport.RedeemInvitationRequest) (*transport.EnrolledCert, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := t.ensureConn(ctx); err != nil {
		return nil, err
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return nil, &transport.RequestError{Method: "RedeemInvitation", Err: &MarshalError{Err: err}}
	}

	data, err := t.call(ctx, methodRedeemInvitation, payload)
	if err != nil {
		return nil, err
	}

	var out transport.EnrolledCert
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, &transport.RequestError{Method: "RedeemInvitation", Err: &UnmarshalError{Err: err}}
	}
	return &out, nil
}

// methodRegister is the PUBLIC user.Register verb.
const methodRegister = "user.Register"

// Register asks for a new account in an open tenant via the PUBLIC
// user.Register method; it needs no credential.
func (t *Transport) Register(ctx context.Context, req *transport.RegisterRequest) (*transport.RegisterResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "Register", Err: &transport.NilRequestError{}}
	}
	if err := t.ensureConn(ctx); err != nil {
		return nil, err
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return nil, &transport.RequestError{Method: "Register", Err: &MarshalError{Err: err}}
	}

	data, err := t.call(ctx, methodRegister, payload)
	if err != nil {
		return nil, err
	}

	var out transport.RegisterResult
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, &transport.RequestError{Method: "Register", Err: &UnmarshalError{Err: err}}
	}
	return &out, nil
}

// BeginRedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) BeginRedeemInvitationWithFactor(context.Context, *transport.BeginRedeemInvitationFactorRequest) (*transport.EnrollmentChallenge, error) {
	return nil, transport.RefuseEmbeddedOnly("quic", transport.OpBeginRedeemInvitationWithFactor)
}

// RedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) RedeemInvitationWithFactor(context.Context, *transport.RedeemInvitationFactorRequest) (*transport.AuthFactorAddResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("quic", transport.OpRedeemInvitationWithFactor)
}
