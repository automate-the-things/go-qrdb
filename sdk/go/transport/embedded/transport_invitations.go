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
	"bytes"
	"context"
	"maps"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface check.
var _ transport.InvitationClient = (*Transport)(nil)

// InviteUser implements transport.InvitationClient. It is gated and
// authorized like every other authenticated write: a sealed barrier or an
// unauthorized caller refuses it before the service is ever reached.
func (t *Transport) InviteUser(ctx context.Context, req *transport.InviteUserRequest) (*transport.Invitation, error) {
	ctx, err := t.admit(ctx, "InviteUser")
	if err != nil {
		return nil, err
	}
	if t.invitations == nil {
		return nil, &transport.NotImplementedError{Method: "InviteUser"}
	}
	tenantID, err := tenant.Confine(ctx, "", "invite a user")
	if err != nil {
		return nil, err
	}
	if err := t.authorizeTenant(ctx, tenantID, permission.UsersInvite); err != nil {
		return nil, err
	}
	inv, err := t.invitations.InviteUser(ctx, &service.InviteUserRequest{
		TenantID:          tenantID,
		Username:          req.Username,
		Email:             req.Email,
		Name:              req.Name,
		RoleIDs:           req.RoleIDs,
		KeyPinFingerprint: req.KeyPinFingerprint,
	})
	if err != nil {
		return nil, err
	}
	return invitationToTransport(inv), nil
}

// RedeemInvitation implements transport.InvitationClient. It still runs
// t.gate (a sealed barrier can serve no invitation data, so it refuses with
// *BarrierSealedError exactly like every other operation), but carries NO
// identity and NO authorization check beyond that -- the token is the
// authority, exactly as every other transport's redemption route skips
// authentication and authorization for this one verb. The service itself
// collapses every refusal before the token is spent into one opaque error
// (service.InvitationInvalidError).
func (t *Transport) RedeemInvitation(ctx context.Context, req *transport.RedeemInvitationRequest) (*transport.EnrolledCert, error) {
	ctx, err := t.admit(ctx, "RedeemInvitation")
	if err != nil {
		return nil, err
	}
	if t.invitations == nil {
		return nil, &transport.NotImplementedError{Method: "RedeemInvitation"}
	}
	// A fixed source, exactly as CeremonyInitialize/CeremonySignCSR inject
	// one: there is no network peer to bucket redemption throttling by, and
	// every in-process caller of this host shares one bucket, same as them.
	ctx = auth.WithRemoteAddr(ctx, "embedded")
	enrolled, err := t.invitations.RedeemInvitation(ctx, &service.RedeemInvitationRequest{
		TenantID: req.TenantID,
		Token:    req.Token,
		CSRPEM:   []byte(req.CSRPEM),
		CertPEM:  []byte(req.CertPEM),
		ChainPEM: []byte(req.ChainPEM),
	})
	if err != nil {
		return nil, err
	}
	return enrolledToTransport(enrolled), nil
}

// invitationFactorRedeemer returns the service and the enroller the two steps
// below need. Without either the redemption is refused.
func (t *Transport) invitationFactorRedeemer(method string) (service.InvitationFactorRedeemer, FactorEnroller, error) {
	svc, ok := t.invitations.(service.InvitationFactorRedeemer)
	if !ok {
		return nil, nil, &transport.NotImplementedError{Method: method}
	}
	enroller := t.factorEnrollers[transport.FactorTypeFIDO2]
	if enroller == nil {
		return nil, nil, &transport.FactorTypeUnsupportedError{Type: string(transport.FactorTypeFIDO2)}
	}
	return svc, enroller, nil
}

// BeginRedeemInvitationWithFactor implements transport.InvitationClient. The
// token is its caller's only authority, so it passes admitLogin and reads no
// identity. A challenge is issued only for a redeemable token of a pending
// account, and nothing is persisted.
func (t *Transport) BeginRedeemInvitationWithFactor(ctx context.Context, req *transport.BeginRedeemInvitationFactorRequest) (*transport.EnrollmentChallenge, error) {
	const method = transport.OpBeginRedeemInvitationWithFactor
	if err := t.admitLogin(method); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	svc, enroller, err := t.invitationFactorRedeemer(method)
	if err != nil {
		return nil, err
	}
	if req.Type != transport.FactorTypeFIDO2 {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(req.Type)}
	}
	ctx = auth.WithRemoteAddr(ctx, "embedded") // as RedeemInvitation
	subject, err := svc.PrepareInvitationFactor(ctx, &service.PrepareInvitationFactorRequest{
		TenantID: req.TenantID,
		Token:    req.Token,
		Type:     factorTypeToDomain(req.Type),
	})
	if err != nil {
		return nil, err
	}
	challenge, metadata, expiresAt, err := enroller.BeginEnrollment(ctx, enrollSubject(req.TenantID, *subject))
	if err != nil {
		return nil, err
	}
	now := t.nowFunc()
	if latest := now.Add(loginSessionTTL); expiresAt.IsZero() || expiresAt.After(latest) {
		expiresAt = latest
	}
	session := enrollSession{
		id:           uuid.NewString(),
		tenantID:     req.TenantID,
		factorType:   req.Type,
		invitationID: subject.InvitationID,
		userID:       subject.UserID,
		challenge:    challenge,
		metadata:     metadata,
		expiresAt:    expiresAt,
	}
	t.enrollSessions.put(session, now)
	return &transport.EnrollmentChallenge{
		SessionID:         session.id,
		Challenge:         bytes.Clone(challenge),
		ChallengeMetadata: maps.Clone(metadata),
		ExpiresAt:         expiresAt,
	}, nil
}

// RedeemInvitationWithFactor implements transport.InvitationClient. The
// service checks the token and the account, then asks for the proof: one
// answer to the challenge the server issued for this invitation, verified by
// the host's enroller. Every refusal of the proof is the opaque
// *service.InvitationInvalidError.
func (t *Transport) RedeemInvitationWithFactor(ctx context.Context, req *transport.RedeemInvitationFactorRequest) (*transport.AuthFactorAddResponse, error) {
	const method = transport.OpRedeemInvitationWithFactor
	if err := t.admitLogin(method); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	svc, enroller, err := t.invitationFactorRedeemer(method)
	if err != nil {
		return nil, err
	}
	if req.Factor.SessionID == "" {
		return nil, &transport.FactorVerificationError{Reason: "enrollment session is empty"}
	}
	if len(req.Factor.Response) == 0 {
		return nil, &transport.FactorVerificationError{Reason: "enrollment response is empty"}
	}
	ctx = auth.WithRemoteAddr(ctx, "embedded") // as RedeemInvitation
	redeemed, err := svc.RedeemInvitationWithFactor(ctx, &service.RedeemInvitationFactorRequest{
		TenantID: req.TenantID,
		Token:    req.Token,
		Enrol: func(ctx context.Context, subject service.InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
			session, ok := t.enrollSessions.take(req.Factor.SessionID)
			if !ok || !t.nowFunc().Before(session.expiresAt) ||
				session.tenantID != req.TenantID || session.invitationID != subject.InvitationID || session.userID != subject.UserID {
				return nil, auth.VerifiedAttestation{}, &transport.FactorVerificationError{Reason: "no open enrollment session for this invitation"}
			}
			return enroller.VerifyEnrollment(ctx, enrollSubject(req.TenantID, subject), transport.EnrollmentProof{
				Type:              session.factorType,
				Challenge:         session.challenge,
				ChallengeMetadata: session.metadata,
				Response:          req.Factor.Response,
				MethodMetadata:    req.Factor.MethodMetadata,
			})
		},
	})
	if err != nil {
		return nil, err
	}
	return &transport.AuthFactorAddResponse{Factor: domainToUserAuthRecord(redeemed.Factor), FactorSetVersion: redeemed.FactorSetVersion}, nil
}

// enrollSubject names the invited account to the host's enroller.
func enrollSubject(tenantID string, s service.InvitationFactorSubject) transport.EnrollSubject {
	return transport.EnrollSubject{TenantID: tenantID, UserID: s.UserID, Username: s.Username}
}

// Register is the PUBLIC Register verb: a caller with no account asks for
// one in an open tenant. The registration service enforces the tenant's
// registration mode; a transport without one is invite_only and refuses
// with service.ErrRegistrationClosed, the error an invite_only, unknown or
// inactive tenant gives.
func (t *Transport) Register(ctx context.Context, req *transport.RegisterRequest) (*transport.RegisterResult, error) {
	ctx, err := t.admit(ctx, "Register")
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "Register", Err: &transport.NilRequestError{}}
	}
	if t.registration == nil {
		return nil, service.ErrRegistrationClosed
	}
	// A fixed source, as RedeemInvitation injects one: every in-process
	// caller of this host shares one users:create bucket.
	ctx = auth.WithRemoteAddr(ctx, "embedded")
	res, err := t.registration.Register(ctx, &service.RegistrationRequest{
		TenantID: req.TenantID,
		Username: req.Username,
		Email:    req.Email,
		Name:     req.Name,
		CSRPEM:   []byte(req.CSRPEM),
		CertPEM:  []byte(req.CertPEM),
		ChainPEM: []byte(req.ChainPEM),
	})
	if err != nil {
		return nil, err
	}
	out := &transport.RegisterResult{UserID: res.UserID, Username: res.Username, TenantID: res.TenantID, Pending: res.Pending}
	if res.Certificate != nil {
		out.Certificate = enrolledToTransport(res.Certificate)
	}
	return out, nil
}

// invitationToTransport converts a service.Invitation to the wire type.
func invitationToTransport(inv *service.Invitation) *transport.Invitation {
	return &transport.Invitation{
		ID:                inv.ID,
		Token:             inv.Token,
		ExpiresAt:         inv.ExpiresAt,
		UserID:            inv.UserID,
		Username:          inv.Username,
		TenantID:          inv.TenantID,
		Created:           inv.Created,
		KeyPinFingerprint: inv.KeyPinFingerprint,
	}
}
