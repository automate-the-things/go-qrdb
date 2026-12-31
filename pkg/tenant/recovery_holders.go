package tenant

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TenantRecoveryHolderServicer is the tenant barrier's recovery domain: the
// holders of the shares of the recovery key that wraps the tenant root key
// for a disaster recovery (seal.OpRecover through TenantBarrierQuorumSubmit).
// It is kept apart from TenantServicer so the transports reach it through
// RecoveryHolders, and a service without a seal subsystem refuses it with
// ErrBarrierNotEnabled.
type TenantRecoveryHolderServicer interface {
	// TenantBarrierRecoveryOfficerRegister enrolls a recovery holder.
	TenantBarrierRecoveryOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error)
	// TenantBarrierRecoveryOfficerList lists the enrolled recovery holders.
	TenantBarrierRecoveryOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error)
	// TenantBarrierRecoveryShareClaimBegin opens a recovery share claim.
	TenantBarrierRecoveryShareClaimBegin(ctx context.Context, tenantID, username, callerCertThumbprint string) (*ceremony.ChallengeResponse, error)
	// TenantBarrierRecoveryShareClaimComplete completes a recovery share claim.
	TenantBarrierRecoveryShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, callerCertThumbprint string) (*ceremony.ShareClaimResult, error)
	// TenantBarrierRecoveryGenerate splits a recovery key over the holders.
	TenantBarrierRecoveryGenerate(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error)
}

var _ TenantRecoveryHolderServicer = (*TenantService)(nil)

// RecoveryHolders returns svc's recovery domain, or ErrBarrierNotEnabled
// when svc has none (the KV service, which has no seal subsystem).
func RecoveryHolders(svc TenantServicer) (TenantRecoveryHolderServicer, error) {
	if r, ok := svc.(TenantRecoveryHolderServicer); ok {
		return r, nil
	}
	return nil, ErrBarrierNotEnabled
}
