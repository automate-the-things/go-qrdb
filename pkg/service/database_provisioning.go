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

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// backendProvisioningPermission is the permission a database backend needs in
// addition to databases:create: a backend: raft database is a dedicated Raft
// group, privileged provisioning.
var backendProvisioningPermission = map[database.BackendType]permission.Permission{
	database.BackendRaft: permission.DatabasesCreateRaft,
}

// isolationProvisioningPermission is the permission every database of a
// tenant with the given isolation tier needs in addition to databases:create:
// a volume-isolated tenant's database lives on the tenant's dedicated volume,
// and a raft-isolated tenant's database is a dedicated Raft group.
var isolationProvisioningPermission = map[tenant.IsolationType]permission.Permission{
	tenant.IsolationVolume: permission.DatabasesCreateVolume,
	tenant.IsolationRaft:   permission.DatabasesCreateRaft,
}

// ProvisioningPermissions returns the permissions creating cfg for a tenant of
// the given isolation tier needs in addition to databases:create, without
// duplicates, backend first.
func ProvisioningPermissions(cfg database.DatabaseConfig, isolation tenant.IsolationType) []permission.Permission {
	var perms []permission.Permission
	if p, ok := backendProvisioningPermission[cfg.Backend]; ok {
		perms = append(perms, p)
	}
	if p, ok := isolationProvisioningPermission[isolation]; ok && (len(perms) == 0 || perms[0] != p) {
		perms = append(perms, p)
	}
	return perms
}

// ProvisioningAuthorizer decides one permission for the identity in ctx
// against tenantID. It is satisfied by *middleware.AuthMiddleware's
// AuthorizeTenantTarget: a re-check behind the transport's entry check, so it
// charges no second rate-limit token and records only a refusal.
type ProvisioningAuthorizer interface {
	AuthorizeTenantTarget(ctx context.Context, tenantID string, perm permission.Permission) error
}

// ProvisioningDeniedError is returned when a database create is refused a
// provisioning permission it needs in addition to databases:create. Err is
// the authorizer's refusal, so its classification -- 403 for a missing grant,
// 503 for an audit sink that could not record the refusal -- is preserved
// through Unwrap.
type ProvisioningDeniedError struct {
	TenantID   string
	Database   string
	Permission permission.Permission
	Err        error
}

// Error returns a human-readable description.
func (e *ProvisioningDeniedError) Error() string {
	return "service: creating database " + e.Database + " needs " + string(e.Permission) + ": " + e.Err.Error()
}

// Unwrap returns the authorizer's refusal.
func (e *ProvisioningDeniedError) Unwrap() error { return e.Err }

// provisioningAuthorizedDatabaseService checks the provisioning permissions of
// every create before it reaches the database service. The transports' entry
// check can only check databases:create -- the route's permission -- because
// which provisioning permission a create needs depends on the request's
// backend and on the tenant's isolation tier; this is where both are known.
type provisioningAuthorizedDatabaseService struct {
	DatabaseServicer
	authz   ProvisioningAuthorizer
	tenants TenantInfoLookup
	resolve func(database.DatabaseConfig) database.DatabaseConfig
}

var (
	_ DatabaseServicer          = (*provisioningAuthorizedDatabaseService)(nil)
	_ DatabaseCredentialCreator = (*provisioningAuthorizedDatabaseService)(nil)
	_ DatabaseHolderServicer    = (*provisioningAuthorizedDatabaseService)(nil)
)

// NewProvisioningAuthorizedDatabaseService returns inner with every create
// checked for the provisioning permissions ProvisioningPermissions names,
// against the context's tenant, through authz. tenants resolves a tenant's
// isolation tier; without it only the backend decides. resolve applies the
// node's database_defaults (database.Manager.ResolveDefaults) so the
// permissions are those of the configuration the manager records; nil checks
// the request as given. Every other method is inner's.
func NewProvisioningAuthorizedDatabaseService(inner DatabaseServicer, authz ProvisioningAuthorizer, tenants TenantInfoLookup, resolve func(database.DatabaseConfig) database.DatabaseConfig) DatabaseServicer {
	return &provisioningAuthorizedDatabaseService{DatabaseServicer: inner, authz: authz, tenants: tenants, resolve: resolve}
}

// DatabaseDefaultsResolver is a database service that can resolve a create
// request against the node's database_defaults, so a provisioning check sees
// the configuration the create will actually build.
type DatabaseDefaultsResolver interface {
	ResolveDefaults(database.DatabaseConfig) database.DatabaseConfig
}

var _ DatabaseDefaultsResolver = (*DatabaseService)(nil)

// ResolveDefaults resolves cfg against the database_defaults of the manager
// that performs this service's creates.
func (s *DatabaseService) ResolveDefaults(cfg database.DatabaseConfig) database.DatabaseConfig {
	return s.manager.ResolveDefaults(cfg)
}

// authorize checks every provisioning permission cfg needs for the context's
// tenant. A tenant whose isolation tier cannot be read is refused with the
// lookup's error: the tier decides what the create provisions.
func (s *provisioningAuthorizedDatabaseService) authorize(ctx context.Context, cfg database.DatabaseConfig) error {
	tenantID := tenant.FromContext(ctx)
	var isolation tenant.IsolationType
	if s.tenants != nil && !tenantid.IsSystem(tenantID) {
		info, err := s.tenants.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if info != nil {
			isolation = info.EffectiveIsolationType()
		}
	}
	// Authorize the configuration the manager records: a request that omits
	// its backend under a node raft default needs databases:create_raft.
	// The resolved copy only feeds the permission set; the request passes
	// on unchanged.
	resolved := cfg
	if s.resolve != nil {
		resolved = s.resolve(cfg)
	}
	for _, perm := range ProvisioningPermissions(resolved, isolation) {
		if err := s.authz.AuthorizeTenantTarget(ctx, tenantID, perm); err != nil {
			return &ProvisioningDeniedError{TenantID: tenantID, Database: cfg.Name, Permission: perm, Err: err}
		}
	}
	return nil
}

// CreateForTenant checks the provisioning permissions, then creates.
func (s *provisioningAuthorizedDatabaseService) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if err := s.authorize(ctx, cfg); err != nil {
		return nil, err
	}
	return s.DatabaseServicer.CreateForTenant(ctx, cfg)
}

// CreateForTenantWithCredentials checks the provisioning permissions, then
// creates through inner's credentialed path when it has one.
func (s *provisioningAuthorizedDatabaseService) CreateForTenantWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	if err := s.authorize(ctx, cfg); err != nil {
		return nil, err
	}
	return CreateDatabaseForTenantWithCredentials(ctx, s.DatabaseServicer, cfg, creds)
}

// CreateWithCredentials checks the provisioning permissions, then creates
// through inner's credentialed path. inner must support it: a credentialed
// create cannot drop its credentials.
func (s *provisioningAuthorizedDatabaseService) CreateWithCredentials(ctx context.Context, cfg database.DatabaseConfig, creds seal.Credentials) (*database.DatabaseInfo, error) {
	if err := s.authorize(ctx, cfg); err != nil {
		return nil, err
	}
	cc, ok := s.DatabaseServicer.(DatabaseCredentialCreator)
	if !ok {
		return nil, &CapabilityUnsupportedError{Message: "database: the database service does not support credentialed creation"}
	}
	return cc.CreateWithCredentials(ctx, cfg, creds)
}

// databaseHolders returns the inner DatabaseServicer as a DatabaseHolderServicer
// when it supports database share-holder custody. Provisioning authorization
// (databases:create and its backend-specific permissions) has nothing to do
// with managing a database's already-provisioned barrier holders, so every
// method below is a pure passthrough -- unlike CreateWithCredentials, none of
// them calls s.authorize.
func (s *provisioningAuthorizedDatabaseService) databaseHolders() (DatabaseHolderServicer, error) {
	hs, ok := s.DatabaseServicer.(DatabaseHolderServicer)
	if !ok {
		return nil, &CapabilityUnsupportedError{Message: "database: the database service does not support share-holder custody"}
	}
	return hs, nil
}

// DatabaseBarrierOfficerRegister delegates to inner when it supports
// database share-holder custody.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierOfficerRegister(ctx context.Context, name string, req *BarrierOfficerRegisterRequest) (*BarrierOfficerRegisterResult, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierOfficerRegister(ctx, name, req)
}

// DatabaseBarrierOfficerList delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierOfficerList(ctx context.Context, name string) ([]*BarrierOfficerStatus, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierOfficerList(ctx, name)
}

// DatabaseBarrierShamirInitialize delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierShamirInitialize(ctx context.Context, name string, policy seal.FactorPolicy) (*ShamirInitInfo, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierShamirInitialize(ctx, name, policy)
}

// DatabaseBarrierShareClaimBegin delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierShareClaimBegin(ctx context.Context, name, username, callerCertThumbprint string) (*BarrierShareClaimChallenge, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierShareClaimBegin(ctx, name, username, callerCertThumbprint)
}

// DatabaseBarrierShareClaimComplete delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierShareClaimComplete(ctx context.Context, name, username, nonceHex string, signature []byte, callerCertThumbprint string) (*BarrierShareClaimResult, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierShareClaimComplete(ctx, name, username, nonceHex, signature, callerCertThumbprint)
}

// DatabaseBarrierQuorumBegin delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierQuorumBegin(ctx context.Context, name string, req *QuorumBeginRequest) (*QuorumChallengeInfo, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierQuorumBegin(ctx, name, req)
}

// DatabaseBarrierQuorumSubmit delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierQuorumSubmit(ctx context.Context, name string, req *QuorumSubmitRequest) (*QuorumOutcomeInfo, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierQuorumSubmit(ctx, name, req)
}

// DatabaseBarrierRekeyStart delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierRekeyStart(ctx context.Context, name string, threshold int, policy seal.FactorPolicy) (*QuorumRoundInfo, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierRekeyStart(ctx, name, threshold, policy)
}

// DatabaseBarrierOfficerRevoke delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierOfficerRevoke(ctx context.Context, name, username string, threshold int) (*QuorumRoundInfo, error) {
	hs, err := s.databaseHolders()
	if err != nil {
		return nil, err
	}
	return hs.DatabaseBarrierOfficerRevoke(ctx, name, username, threshold)
}

// DatabaseBarrierOfficerUnenrol delegates to inner.
func (s *provisioningAuthorizedDatabaseService) DatabaseBarrierOfficerUnenrol(ctx context.Context, name, username string) error {
	hs, err := s.databaseHolders()
	if err != nil {
		return err
	}
	return hs.DatabaseBarrierOfficerUnenrol(ctx, name, username)
}
