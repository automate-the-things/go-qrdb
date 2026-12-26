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

package transport

import "context"

// The share-holder operations of a tenant-owned database's barrier. Each
// verifies the database belongs to this tenant before it is forwarded, as
// every other per-database operation does; a nil request names no database
// and is refused.

// DatabaseBarrierOfficerRegister enrols a holder of a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierOfficerRegister(ctx context.Context, req *DatabaseOfficerRegisterRequest) (*OfficerRegisterResponse, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierOfficerRegister"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierOfficerRegister(ctx, req)
}

// DatabaseBarrierOfficerList lists a tenant-owned database's holders.
func (t *TenantDatabaseClient) DatabaseBarrierOfficerList(ctx context.Context, name string) ([]*OfficerStatus, error) {
	if err := t.verifyOwnership(ctx, name); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierOfficerList(ctx, name)
}

// DatabaseBarrierShamirInitialize initializes a tenant-owned database's
// custody.
func (t *TenantDatabaseClient) DatabaseBarrierShamirInitialize(ctx context.Context, req *DatabaseShamirInitializeRequest) (*BarrierInitializeShamirResponse, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierShamirInitialize"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierShamirInitialize(ctx, req)
}

// DatabaseBarrierShareClaimBegin opens a claim on a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierShareClaimBegin(ctx context.Context, req *DatabaseShareClaimBeginRequest) (*ShareClaimBeginResponse, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierShareClaimBegin"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierShareClaimBegin(ctx, req)
}

// DatabaseBarrierShareClaimComplete completes a claim on a tenant-owned
// database.
func (t *TenantDatabaseClient) DatabaseBarrierShareClaimComplete(ctx context.Context, req *DatabaseShareClaimCompleteRequest) (*ShareClaimCompleteResponse, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierShareClaimComplete"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierShareClaimComplete(ctx, req)
}

// DatabaseBarrierQuorumBegin issues a quorum challenge on a tenant-owned
// database.
func (t *TenantDatabaseClient) DatabaseBarrierQuorumBegin(ctx context.Context, req *DatabaseQuorumBeginRequest) (*QuorumChallenge, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierQuorumBegin"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierQuorumBegin(ctx, req)
}

// DatabaseBarrierQuorumSubmit submits a share on a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierQuorumSubmit(ctx context.Context, req *DatabaseQuorumSubmitRequest) (*QuorumOutcome, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierQuorumSubmit"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierQuorumSubmit(ctx, req)
}

// DatabaseBarrierRekeyStart opens a rekey round on a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierRekeyStart(ctx context.Context, req *DatabaseRekeyStartRequest) (*QuorumRound, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierRekeyStart"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierRekeyStart(ctx, req)
}

// DatabaseBarrierOfficerRevoke revokes a holder of a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierOfficerRevoke(ctx context.Context, req *DatabaseOfficerRevokeRequest) (*QuorumRound, error) {
	if req == nil {
		return nil, &DatabaseNameRequiredError{Method: "DatabaseBarrierOfficerRevoke"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierOfficerRevoke(ctx, req)
}

// DatabaseBarrierOfficerUnenrol removes a holder of a tenant-owned database
// before its custody is initialized.
func (t *TenantDatabaseClient) DatabaseBarrierOfficerUnenrol(ctx context.Context, req *DatabaseOfficerUnenrolRequest) error {
	if req == nil {
		return &DatabaseNameRequiredError{Method: "DatabaseBarrierOfficerUnenrol"}
	}
	if err := t.verifyOwnership(ctx, req.Database); err != nil {
		return err
	}
	return t.inner.DatabaseBarrierOfficerUnenrol(ctx, req)
}
