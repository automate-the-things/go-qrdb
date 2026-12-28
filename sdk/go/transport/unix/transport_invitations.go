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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollconv"
)

// Compile-time interface check.
var _ transport.InvitationClient = (*Transport)(nil)

// InviteUser creates a pending account in the caller's own tenant, or
// re-invites one, and returns its one-time enrolment token.
func (t *Transport) InviteUser(ctx context.Context, req *transport.InviteUserRequest) (*transport.Invitation, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "InviteUser", Err: &transport.NilRequestError{}}
	}
	resp, err := t.client.InviteUser(ctx, &pb.InviteUserRequest{
		Username:          req.Username,
		Email:             req.Email,
		Name:              req.Name,
		RoleIds:           req.RoleIDs,
		KeyPinFingerprint: req.KeyPinFingerprint,
	})
	if err != nil {
		return nil, mapGRPCError("InviteUser", err)
	}
	return enrollconv.Invitation(resp), nil
}

// RedeemInvitation is UNAUTHENTICATED: the token from InviteUser is the
// authority. The server registers this RPC as a public method, so no
// credential is sent or required for this one call. It dials its own
// connection when none exists yet rather than requiring Connect first (see
// transport.InvitationClient): the redeemer holds no credential to connect
// with, and this is the one call this transport serves to an unconnected
// caller.
func (t *Transport) RedeemInvitation(ctx context.Context, req *transport.RedeemInvitationRequest) (*transport.EnrolledCert, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "RedeemInvitation", Err: &transport.NilRequestError{}}
	}
	if err := t.ensureClient(); err != nil {
		return nil, err
	}
	resp, err := t.client.RedeemInvitation(ctx, &pb.RedeemInvitationRequest{
		TenantId: req.TenantID,
		Token:    req.Token,
		CsrPem:   req.CSRPEM,
		CertPem:  req.CertPEM,
		ChainPem: req.ChainPEM,
	})
	if err != nil {
		return nil, mapGRPCError("RedeemInvitation", err)
	}
	return enrollconv.EnrolledCert(resp), nil
}

// Register asks for a new account in an open tenant via the PUBLIC
// Register RPC; it needs no credential.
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
	resp, err := t.client.Register(ctx, &pb.RegisterRequest{
		TenantId: req.TenantID,
		Username: req.Username,
		Email:    req.Email,
		Name:     req.Name,
		CsrPem:   req.CSRPEM,
		CertPem:  req.CertPEM,
		ChainPem: req.ChainPEM,
	})
	if err != nil {
		return nil, mapGRPCError("Register", err)
	}
	out := &transport.RegisterResult{UserID: resp.GetUserId(), Username: resp.GetUsername(), TenantID: resp.GetTenantId(), Pending: resp.GetPending()}
	if c := resp.GetCertificate(); c != nil {
		out.Certificate = enrollconv.EnrolledCert(c)
	}
	return out, nil
}

// BeginRedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) BeginRedeemInvitationWithFactor(context.Context, *transport.BeginRedeemInvitationFactorRequest) (*transport.EnrollmentChallenge, error) {
	return nil, transport.RefuseEmbeddedOnly("unix", transport.OpBeginRedeemInvitationWithFactor)
}

// RedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) RedeemInvitationWithFactor(context.Context, *transport.RedeemInvitationFactorRequest) (*transport.AuthFactorAddResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("unix", transport.OpRedeemInvitationWithFactor)
}
