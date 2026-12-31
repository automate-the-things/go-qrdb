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

import (
	"context"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TenantDatabaseClient wraps a DatabaseClient with automatic tenant scoping.
// All create operations inject the tenant ID, and all read/list operations
// filter results to only databases owned by this tenant. Follows the same
// pattern as TenantKVClient.
type TenantDatabaseClient struct {
	inner    DatabaseClient
	tenantID string
}

// WithTenantDatabase creates a new TenantDatabaseClient that scopes all
// database operations to the given tenant. The tenantID must not be empty
// or contain path separators.
func WithTenantDatabase(client DatabaseClient, tenantID string) (*TenantDatabaseClient, error) {
	if tenantID == "" {
		return nil, &ConfigError{Field: "tenantID", Reason: "must not be empty"}
	}
	if strings.Contains(tenantID, "/") || strings.Contains(tenantID, "\\") || strings.Contains(tenantID, "..") {
		return nil, &ConfigError{Field: "tenantID", Reason: "must not contain path separators or '..'"}
	}
	return &TenantDatabaseClient{
		inner:    client,
		tenantID: tenantID,
	}, nil
}

// TenantID returns the tenant ID used for database scoping.
func (t *TenantDatabaseClient) TenantID() string {
	return t.tenantID
}

// CreateDatabase creates a new database with the tenant ID injected into
// the request.
func (t *TenantDatabaseClient) CreateDatabase(ctx context.Context, req CreateDatabaseRequest) (*DatabaseInfo, error) {
	req.TenantID = t.tenantID
	return t.inner.CreateDatabase(ctx, req)
}

// GetDatabase returns information about a database, verifying it belongs
// to this tenant.
func (t *TenantDatabaseClient) GetDatabase(ctx context.Context, name string) (*DatabaseInfo, error) {
	info, err := t.inner.GetDatabase(ctx, name)
	if err != nil {
		return nil, err
	}
	if info.Name != name {
		return nil, &DatabaseNotFoundError{Name: name}
	}
	if !t.owns(info.TenantID) {
		return nil, &TenantDatabaseAccessDeniedError{TenantID: t.tenantID, Database: name}
	}
	return info, nil
}

// ListDatabases returns only databases owned by this tenant.
func (t *TenantDatabaseClient) ListDatabases(ctx context.Context) ([]DatabaseInfo, error) {
	all, err := t.inner.ListDatabases(ctx)
	if err != nil {
		return nil, err
	}
	filtered := make([]DatabaseInfo, 0, len(all))
	for _, db := range all {
		if t.owns(db.TenantID) {
			filtered = append(filtered, db)
		}
	}
	return filtered, nil
}

// DropDatabase removes a database after verifying tenant ownership.
func (t *TenantDatabaseClient) DropDatabase(ctx context.Context, name string) error {
	if err := t.verifyOwnership(ctx, name); err != nil {
		return err
	}
	return t.inner.DropDatabase(ctx, name)
}

// UpdateDatabaseProtocol updates wire protocol config for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseProtocol(ctx context.Context, req UpdateDatabaseProtocolRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseProtocol(ctx, req)
}

// UpdateDatabaseEtcd updates etcd wire protocol config for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseEtcd(ctx context.Context, req UpdateDatabaseEtcdRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseEtcd(ctx, req)
}

// UpdateDatabaseRaft updates Raft config for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseRaft(ctx context.Context, req UpdateDatabaseRaftRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseRaft(ctx, req)
}

// ScaleDatabase changes the replication factor for a tenant-owned database.
func (t *TenantDatabaseClient) ScaleDatabase(ctx context.Context, req ScaleDatabaseRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.ScaleDatabase(ctx, req)
}

// UpdateDatabaseBarrier updates barrier config for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseBarrier(ctx context.Context, req UpdateDatabaseBarrierRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseBarrier(ctx, req)
}

// UpdateDatabaseConnection updates connection config for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseConnection(ctx context.Context, req UpdateDatabaseConnectionRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseConnection(ctx, req)
}

// UpdateDatabaseSQL updates SQL settings for a tenant-owned database.
func (t *TenantDatabaseClient) UpdateDatabaseSQL(ctx context.Context, req UpdateDatabaseSQLRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseSQL(ctx, req)
}

// UpdateDatabaseCompaction sets the compaction policy of a tenant-owned
// database.
func (t *TenantDatabaseClient) UpdateDatabaseCompaction(ctx context.Context, req UpdateDatabaseCompactionRequest) (*DatabaseInfo, error) {
	if err := t.verifyOwnership(ctx, req.Name); err != nil {
		return nil, err
	}
	return t.inner.UpdateDatabaseCompaction(ctx, req)
}

// SealDatabase seals the barrier for a tenant-owned database.
func (t *TenantDatabaseClient) SealDatabase(ctx context.Context, name string) error {
	if err := t.verifyOwnership(ctx, name); err != nil {
		return err
	}
	return t.inner.SealDatabase(ctx, name)
}

// UnsealDatabase unseals the barrier for a tenant-owned database.
func (t *TenantDatabaseClient) UnsealDatabase(ctx context.Context, name, secret string) error {
	if err := t.verifyOwnership(ctx, name); err != nil {
		return err
	}
	return t.inner.UnsealDatabase(ctx, name, secret)
}

// DatabaseBarrierStatus returns the barrier status for a tenant-owned database.
func (t *TenantDatabaseClient) DatabaseBarrierStatus(ctx context.Context, name string) (*DatabaseBarrierStatus, error) {
	if err := t.verifyOwnership(ctx, name); err != nil {
		return nil, err
	}
	return t.inner.DatabaseBarrierStatus(ctx, name)
}

// owns reports whether a database with the given owner belongs to this tenant.
// It is the server's rule: a database without an owner is the system tenant's,
// and the server reports no owner for a database the system tenant creates.
func (t *TenantDatabaseClient) owns(owner string) bool {
	return tenantid.Normalize(owner) == tenantid.Normalize(t.tenantID)
}

// verifyOwnership checks that the named database belongs to this tenant.
func (t *TenantDatabaseClient) verifyOwnership(ctx context.Context, name string) error {
	info, err := t.inner.GetDatabase(ctx, name)
	if err != nil {
		return err
	}
	if info.Name != name {
		return &DatabaseNotFoundError{Name: name}
	}
	if !t.owns(info.TenantID) {
		return &TenantDatabaseAccessDeniedError{TenantID: t.tenantID, Database: name}
	}
	return nil
}

// Compile-time check: TenantDatabaseClient implements DatabaseClient.
var _ DatabaseClient = (*TenantDatabaseClient)(nil)
