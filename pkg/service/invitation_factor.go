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

package service

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/invite"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// factorRedemptionRecordTimeout bounds what follows a committed redemption:
// the account's audit records, the invitation's activation mark and the
// settled enrolment record. They run detached from the caller's context.
const factorRedemptionRecordTimeout = 5 * time.Second

// InvitationFactorRedeemer redeems an invitation with a passkey instead of a
// certificate: the invited user proves a passkey, and that passkey becomes the
// first factor of the pending account it activates, in one guarded batch.
// *InvitationService implements it.
//
// Both methods are called by somebody nobody has authenticated. A bad token
// and an account that may not be activated get the same
// *InvitationInvalidError, exactly as InvitationServicer.RedeemInvitation
// answers them.
type InvitationFactorRedeemer interface {
	// PrepareInvitationFactor checks that a token can be redeemed with a factor
	// and says for whom, so that a caller can issue that person a challenge. It
	// spends nothing and writes nothing.
	PrepareInvitationFactor(ctx context.Context, req *PrepareInvitationFactorRequest) (*InvitationFactorSubject, error)

	// RedeemInvitationWithFactor makes every check of PrepareInvitationFactor
	// again, has the request's Enrol prove the factor, spends the token and
	// activates the account with the factor as its first.
	//
	// *user.CommitOutcomeUnknownError means the token is spent and the store
	// could not say whether the account was activated: re-read the account.
	RedeemInvitationWithFactor(ctx context.Context, req *RedeemInvitationFactorRequest) (*RedeemedInvitationFactor, error)
}

// PrepareInvitationFactorRequest names the invitation a factor is to be proved
// for. Type is the factor's type; only auth.AuthFactorFIDO2 is accepted.
type PrepareInvitationFactorRequest struct {
	TenantID string
	Token    string
	Type     auth.AuthFactorType
}

// InvitationFactorSubject is who a redemption enrols a factor for.
type InvitationFactorSubject struct {
	InvitationID string
	UserID       uint64
	Username     string
}

// RedeemInvitationFactorRequest redeems Token in TenantID with the factor
// Enrol returns.
type RedeemInvitationFactorRequest struct {
	TenantID string
	Token    string
	// Enrol verifies the invited user's proof and returns the factor to record
	// and what the ceremony proved about its key. It is called once, only for a
	// token and an account that can be redeemed, and before anything is
	// written. Any error it returns refuses the redemption with the opaque
	// answer and leaves the token redeemable.
	Enrol func(ctx context.Context, subject InvitationFactorSubject) (*auth.AuthFactor, auth.VerifiedAttestation, error)
}

// RedeemedInvitationFactor is the recorded factor and the version of the
// user's factor set it was committed in.
type RedeemedInvitationFactor struct {
	Factor           *auth.AuthFactor
	FactorSetVersion uint64
}

// InvitationFactors is the factor store a redemption records a first factor
// in. The factor service and its tenant router implement it.
type InvitationFactors interface {
	// PrepareFirstFactor decides whether factor can be the first of its type of
	// factor.UserID in tenantID and prepares the write. It makes every read the
	// decision needs and writes no factor key, so a refusal costs its caller
	// nothing.
	PrepareFirstFactor(ctx context.Context, tenantID string, factor *auth.AuthFactor, attestation auth.VerifiedAttestation) (FirstFactorEnrolment, error)
}

// FirstFactorEnrolment is a prepared first factor.
type FirstFactorEnrolment interface {
	// Commit writes the factor and activation in one guarded batch: both, or
	// neither. It returns the factor and the factor-set version it committed.
	//
	// An error matching kvstore.ErrNotApplied wrote nothing.
	// *user.CommitOutcomeUnknownError means the store could not say.
	Commit(ctx context.Context, activation *user.PendingActivation) (*auth.AuthFactor, uint64, error)
}

// Compile-time interface check.
var _ InvitationFactorRedeemer = (*InvitationService)(nil)

// PrepareInvitationFactor implements InvitationFactorRedeemer.
func (s *InvitationService) PrepareInvitationFactor(ctx context.Context, req *PrepareInvitationFactorRequest) (*InvitationFactorSubject, error) {
	if err := s.factorsConfigured(); err != nil {
		return nil, err
	}
	if req == nil {
		req = &PrepareInvitationFactorRequest{}
	}
	if err := requireInvitationToken(req.TenantID, req.Token); err != nil {
		return nil, err
	}
	if req.Type != auth.AuthFactorFIDO2 {
		return nil, &auth.FactorTypeUnsupportedError{Type: string(req.Type)}
	}
	_, entity, activation, err := s.redeemableWithFactor(ctx, req.TenantID, req.Token)
	if err != nil {
		return nil, err
	}
	subject := factorSubject(entity, activation)
	return &subject, nil
}

// RedeemInvitationWithFactor implements InvitationFactorRedeemer.
//
// The account is read once. Every check is made on the record decoded from the
// bytes the final batch is guarded on, so an account that changes after it was
// checked -- a role granted, a certificate bound, a disable -- is not
// activated. Every read of the factor store is made before the token is spent;
// after that there is one batch and nothing that can fail for another reason.
func (s *InvitationService) RedeemInvitationWithFactor(ctx context.Context, req *RedeemInvitationFactorRequest) (*RedeemedInvitationFactor, error) {
	if err := s.factorsConfigured(); err != nil {
		return nil, err
	}
	if req == nil {
		req = &RedeemInvitationFactorRequest{}
	}
	if err := requireInvitationToken(req.TenantID, req.Token); err != nil {
		return nil, err
	}
	if req.Enrol == nil {
		return nil, &InvitationFieldError{Field: "factor", Reason: "is required: it proves the redeemer holds the passkey"}
	}
	ctx, entity, activation, err := s.redeemableWithFactor(ctx, req.TenantID, req.Token)
	if err != nil {
		return nil, err
	}

	// The proof. An unknown token never gets here, so the host's verifier is
	// never worked by somebody who holds none.
	proved, attestation, err := req.Enrol(ctx, factorSubject(entity, activation))
	if err != nil || proved == nil || proved.Type != auth.AuthFactorFIDO2 {
		return nil, &InvitationInvalidError{}
	}
	factor := *proved
	factor.Metadata = maps.Clone(factor.Metadata)
	factor.UserID = activation.Pending.ID
	factor.CreatedBy = auth.FactorCreatedBySelf

	ev := certEnrollmentEvent(ctx, req.TenantID, ActionFactorEnroll, map[string]any{
		"username":      activation.Pending.Username,
		"via":           "invitation",
		"invitation_id": entity.ID,
		"factor_type":   string(factor.Type),
	})
	ev.Resource = "authfactor"
	if err := gateCertAuditOn(ctx, s.audit, s.auditPolicy, ev); err != nil {
		return nil, err
	}

	enrolment, err := s.factors.PrepareFirstFactor(ctx, req.TenantID, &factor, attestation)
	if err != nil {
		settleCertAuditOn(ctx, s.audit, ev, err)
		return nil, firstFactorRefusal(err)
	}

	if _, err := s.invites.Redeem(ctx, req.TenantID, req.Token); err != nil {
		settleCertAuditOn(ctx, s.audit, ev, err)
		return nil, invitationRefusal(err)
	}

	recorded, version, err := enrolment.Commit(ctx, activation)
	if err != nil {
		// An unknown outcome is not settled: the trail has a success and a
		// failure to say, and neither is known. The gating record stands.
		if _, unknown := errors.AsType[*user.CommitOutcomeUnknownError](err); !unknown {
			settleCertAuditOn(ctx, s.audit, ev, err)
		}
		return nil, firstFactorRefusal(err)
	}

	// The account is active. What records it must not be lost to a caller that
	// gave up in the meantime.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), factorRedemptionRecordTimeout)
	defer cancel()
	s.activation.ActivationCommitted(rctx, activation)
	s.recordActive(rctx, req.TenantID, activation.Pending)
	settleCertAuditOn(rctx, s.audit, ev, nil)
	return &RedeemedInvitationFactor{Factor: recorded, FactorSetVersion: version}, nil
}

// factorsConfigured reports the first collaborator a redemption with a factor
// needs and does not have.
func (s *InvitationService) factorsConfigured() error {
	if err := s.configured(); err != nil {
		return err
	}
	switch {
	case s.factors == nil:
		return &CertEnrollmentNotConfiguredError{Capability: "auth factors"}
	case s.activation == nil:
		return &CertEnrollmentNotConfiguredError{Capability: "account activation"}
	case s.tenants == nil:
		return &CertEnrollmentNotConfiguredError{Capability: "tenants"}
	}
	return nil
}

// requireInvitationToken refuses a redemption that names no tenant or no token.
func requireInvitationToken(tenantID, token string) error {
	if tenantID == "" {
		return &InvitationFieldError{Field: "tenant_id", Reason: "is required"}
	}
	if token == "" {
		return &InvitationFieldError{Field: "token", Reason: "is required"}
	}
	return nil
}

// redeemableWithFactor makes the checks both methods share: the tenant and the
// throttles as RedeemInvitation judges them, the token, and the account, read
// once. It reaches the invitation store and the user store only and writes
// nothing. The returned context is confined to tenantID.
func (s *InvitationService) redeemableWithFactor(ctx context.Context, tenantID, token string) (context.Context, *invite.Entity, *user.PendingActivation, error) {
	if tenant.ValidateTenantIDShape(tenantID) != nil || !s.allowSource(ctx) ||
		!s.tenantExists(ctx, tenantID) || !s.allowTenant(tenantID) {
		return ctx, nil, nil, &InvitationInvalidError{}
	}
	ctx = tenant.WithTenantID(ctx, tenantID)
	entity, err := s.invites.Lookup(ctx, tenantID, token)
	if err != nil {
		return ctx, nil, nil, invitationRefusal(err)
	}
	// A pinned invitation promises one certificate key. A passkey is not it.
	if entity.KeyPin != "" {
		return ctx, nil, nil, &InvitationInvalidError{}
	}
	userID, err := strconv.ParseUint(entity.UserID, 10, 64)
	if err != nil {
		return ctx, nil, nil, &InvitationInvalidError{}
	}
	activation, err := s.activation.PrepareActivation(ctx, userID)
	if err != nil {
		_, notPending := errors.AsType[*user.AccountNotPendingError](err)
		_, notFound := errors.AsType[*user.UserNotFoundError](err)
		if notPending || notFound {
			return ctx, nil, nil, &InvitationInvalidError{}
		}
		return ctx, nil, nil, err
	}
	if pendingEligible(ctx, tenantID, activation.Pending) != nil {
		return ctx, nil, nil, &InvitationInvalidError{}
	}
	return ctx, entity, activation, nil
}

// factorSubject names whom entity's redemption enrols a factor for.
func factorSubject(entity *invite.Entity, activation *user.PendingActivation) InvitationFactorSubject {
	return InvitationFactorSubject{
		InvitationID: strconv.FormatUint(entity.ID, 10),
		UserID:       activation.Pending.ID,
		Username:     activation.Pending.Username,
	}
}

// invitationRefusal is what the redeemer is told of an invitation-store
// failure: a storage fault as itself, everything else the opaque answer.
func invitationRefusal(err error) error {
	if _, fault := errors.AsType[*invite.StoreError](err); fault {
		return err
	}
	return &InvitationInvalidError{}
}

// firstFactorRefusal is what the redeemer is told of a factor-store refusal.
// Whatever would say something about the account or about another user's
// credential is the opaque answer; a fault, a missing capability and a refused
// record are themselves.
func firstFactorRefusal(err error) error {
	for _, opaque := range []error{
		auth.ErrFactorAlreadyExists, auth.ErrFactorConditionFailed, ErrFactorSetSealed, errFirstFactorCommitLost,
	} {
		if errors.Is(err, opaque) {
			return &InvitationInvalidError{}
		}
	}
	return err
}
