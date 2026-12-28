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

package mcp

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface check.
var _ transport.InvitationClient = (*Transport)(nil)

// Tool names of invitation self-enrolment. These are the client's own copy
// of the wire contract pkg/api/mcp/tools_invitations.go declares
// server-side; the SDK does not import the server package.
const (
	toolUserInvite       = "qrdb_user_invite"
	toolInvitationRedeem = "qrdb_invitation_redeem"
)

// enrollPathSuffix is appended to this transport's configured Address to
// reach the PUBLIC enrolment endpoint invitation redemption is served on --
// a separate MCP server carrying exactly one tool, because the main
// endpoint answers nothing (not even initialize) to an unauthenticated
// caller. See pkg/api/mcp.EnrollPath.
const enrollPathSuffix = "/enroll"

// enrollAddress derives the public enrolment endpoint from this transport's
// configured Address: "https://host/mcp" becomes "https://host/mcp/enroll".
func enrollAddress(address string) string {
	return strings.TrimSuffix(address, "/") + enrollPathSuffix
}

// InviteUser issues a one-time enrolment token for a pending account of the
// caller's own tenant, via the qrdb_user_invite tool on the main
// (authenticated) MCP endpoint. The tool's JSON result tags already match
// transport.Invitation, so it is decoded directly with no wire-specific type.
func (t *Transport) InviteUser(ctx context.Context, req *transport.InviteUserRequest) (*transport.Invitation, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	args := map[string]any{"username": req.Username}
	if req.Email != "" {
		args["email"] = req.Email
	}
	if req.Name != "" {
		args["name"] = req.Name
	}
	if len(req.RoleIDs) > 0 {
		args["role_ids"] = strings.Join(req.RoleIDs, ",")
	}
	if req.KeyPinFingerprint != "" {
		args["key_pin_fingerprint"] = req.KeyPinFingerprint
	}

	text, err := t.callTool(ctx, toolUserInvite, args)
	if err != nil {
		return nil, err
	}

	var inv transport.Invitation
	if err := json.Unmarshal([]byte(text), &inv); err != nil {
		return nil, &transport.RequestError{Method: "InviteUser", Err: &jsonDecodeError{Err: err}}
	}
	return &inv, nil
}

// RedeemInvitation redeems a one-time token via the SEPARATE, public
// enrolment MCP server's one tool (qrdb_invitation_redeem). It dials its own
// client against that endpoint rather than requiring Connect first (see
// transport.InvitationClient): the redeemer holds no credential, and the
// main endpoint this transport's Connect dials answers nothing -- not even
// initialize -- to an unauthenticated caller.
func (t *Transport) RedeemInvitation(ctx context.Context, req *transport.RedeemInvitationRequest) (*transport.EnrolledCert, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	client, err := t.dialMCP(ctx, enrollAddress(t.config.Address), nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()

	args := map[string]any{
		"tenant_id": req.TenantID,
		"token":     req.Token,
		"csr_pem":   req.CSRPEM,
	}
	if req.CertPEM != "" {
		args["cert_pem"] = req.CertPEM
	}
	if req.ChainPEM != "" {
		args["chain_pem"] = req.ChainPEM
	}

	callCtx, cancel := t.callContext(ctx)
	text, err := callToolOn(callCtx, client, toolInvitationRedeem, args)
	cancel()
	if err != nil {
		return nil, err
	}

	var out transport.EnrolledCert
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return nil, &transport.RequestError{Method: "RedeemInvitation", Err: &jsonDecodeError{Err: err}}
	}
	return &out, nil
}

// toolRegister is the PUBLIC Register tool on the main /mcp endpoint.
const toolRegister = "qrdb_register"

// Register asks for a new account in an open tenant via the PUBLIC
// qrdb_register tool. The main endpoint admits a caller with no credential
// to initialize and to its public tools, so Register dials a one-off client
// there rather than requiring Connect first.
func (t *Transport) Register(ctx context.Context, req *transport.RegisterRequest) (*transport.RegisterResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "Register", Err: &transport.NilRequestError{}}
	}

	client, err := t.dialMCP(ctx, t.config.Address, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Close() }()

	args := map[string]any{
		"tenant_id": req.TenantID,
		"username":  req.Username,
		"csr_pem":   req.CSRPEM,
	}
	for k, v := range map[string]string{"email": req.Email, "name": req.Name, "cert_pem": req.CertPEM, "chain_pem": req.ChainPEM} {
		if v != "" {
			args[k] = v
		}
	}

	callCtx, cancel := t.callContext(ctx)
	text, err := callToolOn(callCtx, client, toolRegister, args)
	cancel()
	if err != nil {
		return nil, err
	}

	var out transport.RegisterResult
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		return nil, &transport.RequestError{Method: "Register", Err: &jsonDecodeError{Err: err}}
	}
	return &out, nil
}

// BeginRedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) BeginRedeemInvitationWithFactor(context.Context, *transport.BeginRedeemInvitationFactorRequest) (*transport.EnrollmentChallenge, error) {
	return nil, transport.RefuseEmbeddedOnly("mcp", transport.OpBeginRedeemInvitationWithFactor)
}

// RedeemInvitationWithFactor is embedded-only; it refuses with
// *transport.EmbeddedOnlyError and no network I/O.
func (t *Transport) RedeemInvitationWithFactor(context.Context, *transport.RedeemInvitationFactorRequest) (*transport.AuthFactorAddResponse, error) {
	return nil, transport.RefuseEmbeddedOnly("mcp", transport.OpRedeemInvitationWithFactor)
}
