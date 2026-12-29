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

// Package protectiontest holds a protection reporter whose reports are known,
// for the tests of the transports that serve them: every transport must
// answer with TenantReport and PoolReport, whole.
package protectiontest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

const (
	// Tenant is the one tenant the reporter knows. Its barrier is sealed.
	Tenant = "acme"

	// Pool is the one volume pool the reporter knows.
	Pool = "fast"

	node     = "7"
	keyRef   = "kms://owner-key"
	cipher   = "AES-256-XTS"
	provider = "test-luks"
)

// errVolumeOpened fails a report that opens a volume: it only reads.
var errVolumeOpened = errors.New("protectiontest: a report opened a volume")

// Sources is where the reporter reads from. It counts the reads, so a test
// can hold that a refused caller reached none of them.
type Sources struct {
	reads atomic.Int64
}

// Reads returns how often a report read a source.
func (s *Sources) Reads() int64 { return s.reads.Load() }

// GetTenant returns Tenant's record: it has a barrier of its own.
func (s *Sources) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	s.reads.Add(1)
	if id != Tenant {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationRaft}, nil
}

// TenantBarrierStatus is that of a sealed barrier whose key a provider
// released before.
func (s *Sources) TenantBarrierStatus(_ context.Context, id string) (*tenant.TenantBarrierStatus, error) {
	s.reads.Add(1)
	return &tenant.TenantBarrierStatus{
		TenantID: id, Sealed: true, Initialized: true, Strategy: string(seal.StrategyPassphrase),
		KeyProvider: &tenant.BarrierKeyProviderStatus{Outcome: string(seal.BarrierKeyReleased), Custody: seal.CustodyOwner.String()},
	}, nil
}

// TenantInit returns the terms Tenant's barrier was initialized with.
func (s *Sources) TenantInit(context.Context, string) (tenant.BarrierInitTerms, bool, error) {
	s.reads.Add(1)
	return tenant.BarrierInitTerms{StrategyID: seal.StrategyPassphrase, KeyRef: keyRef}, true, nil
}

// TenantShards returns the one shard Tenant's store runs on.
func (s *Sources) TenantShards(string) []uint64 {
	s.reads.Add(1)
	return []uint64{1}
}

// GetPool returns Pool's catalog record.
func (s *Sources) GetPool(_ context.Context, name string) (*volume.PoolDetail, error) {
	s.reads.Add(1)
	if name != Pool {
		return nil, &volume.PoolNotFoundError{Pool: name}
	}
	return &volume.PoolDetail{PoolView: volume.PoolView{Pool: volume.Pool{Name: name, Provider: provider}}}, nil
}

// Backend describes the node's own credential backend.
func (s *Sources) Backend() credentials.BackendDescriptor {
	s.reads.Add(1)
	return credentials.BackendDescriptor{Name: "local", Provider: "go-qrdb", Custody: credentials.CustodyPlatform}
}

// lockable is a volume provider that encrypts and names its cipher.
type lockable struct{}

func (lockable) Name() string { return provider }

func (lockable) Open(context.Context, volume.Spec) (volume.Volume, error) {
	return nil, errVolumeOpened
}

func (lockable) OpensLockable() bool { return true }

func (lockable) VolumeCipher(context.Context, string) (string, error) { return cipher, nil }

// NewReporter returns a reporter that answers for Tenant and Pool, and the
// sources it reads.
func NewReporter(tb testing.TB) (*protection.Reporter, *Sources) {
	tb.Helper()
	registry := volume.NewRegistry()
	if err := registry.Register(lockable{}); err != nil {
		tb.Fatalf("register the volume provider: %v", err)
	}
	sources := &Sources{}
	return &protection.Reporter{
		NodeID: node, Tenants: sources, InitBook: sources, NodeBarrier: sealtest.UnsealedBarrier(tb),
		VolumePools: sources, VolumeProviders: registry, Credentials: sources,
		RaftLog: &database.RaftWAL{Format: database.WALFormatBarrier}, RaftShards: sources,
	}, sources
}

// TenantReport is the report on Tenant's store.
func TenantReport() *protection.Report {
	return &protection.Report{
		Subject: protection.Subject{Tenant: Tenant},
		NodeID:  node,
		Barrier: protection.BarrierProtection{
			Scope: clusterseal.TenantBarrier(Tenant), Strategy: seal.StrategyPassphrase,
			KeyRef: keyRef, Custody: seal.CustodyOwner.String(),
		},
		RaftLog:     &protection.RaftLogProtection{Encrypted: true},
		Credentials: &protection.CredentialProtection{Backend: "local", Provider: "go-qrdb", Custody: credentials.CustodyPlatform},
	}
}

// PoolReport is the report on Pool.
func PoolReport() *protection.Report {
	return &protection.Report{
		Subject: protection.Subject{VolumePool: Pool},
		NodeID:  node,
		Barrier: protection.BarrierProtection{
			Scope: clusterseal.NodeBarrier(), Strategy: seal.StrategyPassphrase,
			Custody: seal.CustodyOwner.String(), OpenedBy: "credential",
		},
		Encrypted:    new(true),
		VolumeCipher: cipher,
	}
}

// grants is a role service under which every role holds the same permissions.
type grants struct {
	role.RoleServicer

	perms []permission.Permission
}

func (g grants) ResolvePermissions(context.Context, []string) ([]permission.Permission, error) {
	return g.perms, nil
}

func (g grants) GetRole(_ context.Context, id string) (*role.Role, error) {
	return &role.Role{ID: id, Name: id}, nil
}

// Middleware returns the auth middleware of a server on which every role
// holds perms and nothing else.
func Middleware(perms ...permission.Permission) *middleware.AuthMiddleware {
	roles := grants{perms: perms}
	return middleware.New(rbac.New(roles), middleware.WithRoleResolver(roles))
}

// Member returns ctx with the identity of a member of tenantID who holds a
// role there, as a transport binds it after authentication.
func Member(ctx context.Context, tenantID string) context.Context {
	id := &auth.Identity{Subject: "member", TenantID: tenantID, Roles: []string{"member"}}
	return tenant.WithTenantID(auth.WithIdentity(ctx, id), tenantID)
}
