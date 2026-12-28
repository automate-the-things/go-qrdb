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
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	reportNode   = "7"
	reportTenant = "acme"
	reportPool   = "fast"
	reportCipher = "AES-256-XTS"
	reportKeyRef = "kms://owner-key"
)

// reportSources are the sources of a Reporter, counting every read of them.
type reportSources struct {
	fullTenantMock
	reads int
}

func (s *reportSources) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	s.reads++
	return &tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationRaft}, nil
}

// TenantBarrierStatus is that of a sealed barrier whose key a provider
// released before.
func (s *reportSources) TenantBarrierStatus(_ context.Context, id string) (*tenant.TenantBarrierStatus, error) {
	s.reads++
	return &tenant.TenantBarrierStatus{
		TenantID: id, Sealed: true, Initialized: true, Strategy: string(seal.StrategyPassphrase),
		KeyFingerprint: "fingerprint",
		KeyProvider:    &tenant.BarrierKeyProviderStatus{Outcome: string(seal.BarrierKeyReleased), Custody: "owner"},
	}, nil
}

func (s *reportSources) TenantInit(context.Context, string) (tenant.BarrierInitTerms, bool, error) {
	s.reads++
	return tenant.BarrierInitTerms{StrategyID: seal.StrategyPassphrase, KeyRef: reportKeyRef}, true, nil
}

func (s *reportSources) GetPool(_ context.Context, name string) (*volume.PoolDetail, error) {
	s.reads++
	if name != reportPool {
		return nil, &volume.PoolNotFoundError{Pool: name}
	}
	return &volume.PoolDetail{PoolView: volume.PoolView{Pool: volume.Pool{Name: name, Provider: "test-luks"}}}, nil
}

func (s *reportSources) Backend() credentials.BackendDescriptor {
	return credentials.BackendDescriptor{Name: "local", Provider: "go-qrdb", Custody: credentials.CustodyPlatform}
}

// reportProvider is a volume provider that encrypts and names its cipher.
type reportProvider struct{}

func (reportProvider) Name() string { return "test-luks" }

func (reportProvider) Open(context.Context, volume.Spec) (volume.Volume, error) {
	return nil, errors.New("a report opened a volume")
}

func (reportProvider) OpensLockable() bool { return true }

func (reportProvider) VolumeCipher(context.Context, string) (string, error) { return reportCipher, nil }

// reportTransport is a transport with a Reporter over sources, whose every
// identity holds perms.
func reportTransport(t *testing.T, perms ...permission.Permission) (*Transport, *reportSources) {
	t.Helper()
	sources := &reportSources{}
	registry := volume.NewRegistry()
	require.NoError(t, registry.Register(reportProvider{}))
	return newExtTransport(t,
		WithTenantService(sources),
		WithAuthMiddleware(newGrantingAuthMW(perms...)),
		WithProtectionReporter(&protection.Reporter{
			NodeID: reportNode, Tenants: sources, InitBook: sources, NodeBarrier: sealtest.UnsealedBarrier(t),
			VolumePools: sources, VolumeProviders: registry, Credentials: sources,
		})), sources
}

// TestProtectionReport_TenantStore_Authorized: a tenant's own identity with
// tenant_barrier:status reads the report of its store while the barrier is
// sealed. A database-scoped clone of the transport answers the same.
func TestProtectionReport_TenantStore_Authorized(t *testing.T) {
	tr, _ := reportTransport(t, permission.TenantBarrierStatus)
	for name, client := range map[string]*Transport{"transport": tr, "scoped clone": tr.cloneShared()} {
		t.Run(name, func(t *testing.T) {
			got, err := client.TenantProtectionReport(identityCtx(reportTenant, "member"), reportTenant)
			require.NoError(t, err)
			require.Equal(t, &transport.ProtectionReport{
				Tenant: reportTenant,
				NodeID: reportNode,
				Barrier: transport.BarrierProtection{
					Scope: "tenant/" + reportTenant, Strategy: string(seal.StrategyPassphrase),
					KeyRef: reportKeyRef, Custody: "owner",
				},
				Credentials: &transport.CredentialProtection{
					Backend: "local", Provider: "go-qrdb", Custody: string(credentials.CustodyPlatform),
				},
			}, got)
		})
	}
}

// TestProtectionReport_TenantStore_RefusedWithoutPermission: an identity
// without the permission, though it holds others, is refused before anything
// is read, and so is a caller without an identity.
func TestProtectionReport_TenantStore_RefusedWithoutPermission(t *testing.T) {
	tr, sources := reportTransport(t, permission.TenantsRead, permission.VolumePoolRead)
	got, err := tr.TenantProtectionReport(identityCtx(reportTenant, "member"), reportTenant)
	require.ErrorIs(t, err, auth.ErrUnauthorized)
	require.Nil(t, got)

	tr, anonymous := reportTransport(t, permission.TenantBarrierStatus)
	got, err = tr.TenantProtectionReport(t.Context(), reportTenant)
	require.Error(t, err)
	require.Nil(t, got)
	require.Zero(t, sources.reads+anonymous.reads, "a refused caller reached the reporter's sources")
}

// TestProtectionReport_OtherTenantRefused: holding the permission in one
// tenant, the system tenant included, reads no other tenant's report.
func TestProtectionReport_OtherTenantRefused(t *testing.T) {
	tr, sources := reportTransport(t, permission.TenantBarrierStatus)
	for _, caller := range []string{"globex", tenantid.System} {
		got, err := tr.TenantProtectionReport(identityCtx(caller, "member"), reportTenant)
		require.ErrorIs(t, err, auth.ErrUnauthorized, "caller %s", caller)
		require.Nil(t, got)
	}
	require.Zero(t, sources.reads, "a refused caller reached the reporter's sources")
}

// TestProtectionReport_VolumePool: a system-tenant identity with
// volume_pools:read reads a pool's report; without the permission, or from
// another tenant, the read is refused before anything is read.
func TestProtectionReport_VolumePool(t *testing.T) {
	tr, sources := reportTransport(t, permission.VolumePoolRead)
	system := identityCtx(tenantid.System, "member")

	got, err := tr.VolumePoolProtectionReport(identityCtx(reportTenant, "member"), reportPool)
	require.ErrorIs(t, err, auth.ErrUnauthorized)
	require.Nil(t, got)
	ungranted, unread := reportTransport(t, permission.VolumePoolList, permission.TenantBarrierStatus)
	got, err = ungranted.VolumePoolProtectionReport(system, reportPool)
	require.ErrorIs(t, err, auth.ErrUnauthorized)
	require.Nil(t, got)
	require.Zero(t, sources.reads+unread.reads, "a refused caller reached the reporter's sources")

	got, err = tr.VolumePoolProtectionReport(system, reportPool)
	require.NoError(t, err)
	require.Equal(t, &transport.ProtectionReport{
		VolumePool: reportPool,
		NodeID:     reportNode,
		Barrier: transport.BarrierProtection{
			Scope: "node", Strategy: string(seal.StrategyPassphrase), Custody: "owner", OpenedBy: "credential",
		},
		Encrypted:    new(true),
		VolumeCipher: reportCipher,
	}, got)

	_, err = tr.VolumePoolProtectionReport(system, "absent")
	var notFound *volume.PoolNotFoundError
	require.ErrorAs(t, err, &notFound)
}

// TestProtectionReport_NilReporter: a transport without a reporter, or whose
// reporter reads no volume pools, names what is missing, and only to a caller
// it would have answered.
func TestProtectionReport_NilReporter(t *testing.T) {
	member, system := identityCtx(reportTenant, "member"), identityCtx(tenantid.System, "member")
	perms := newGrantingAuthMW(permission.TenantBarrierStatus, permission.VolumePoolRead)
	bare := newExtTransport(t, WithAuthMiddleware(perms))
	noPools := newExtTransport(t, WithAuthMiddleware(perms), WithProtectionReporter(&protection.Reporter{}))

	missing := func(err error, service string) {
		t.Helper()
		var nilService *NilServiceError
		require.ErrorAs(t, err, &nilService)
		require.Equal(t, service, nilService.Service)
	}
	_, err := bare.TenantProtectionReport(member, reportTenant)
	missing(err, "protection.Reporter")
	_, err = bare.VolumePoolProtectionReport(system, reportPool)
	missing(err, "protection.Reporter")
	_, err = noPools.VolumePoolProtectionReport(system, reportPool)
	missing(err, "volume.Service")
	noProviders := newExtTransport(t, WithAuthMiddleware(perms),
		WithProtectionReporter(&protection.Reporter{VolumePools: &reportSources{}}))
	_, err = noProviders.VolumePoolProtectionReport(system, reportPool)
	missing(err, "volume.Registry")

	_, err = bare.TenantProtectionReport(system, reportTenant)
	require.ErrorIs(t, err, auth.ErrUnauthorized)
	_, err = bare.VolumePoolProtectionReport(member, reportPool)
	require.ErrorIs(t, err, auth.ErrUnauthorized)
}

// TestProtectionReport_RaftLog: the conversion states a Raft log's protection
// exactly when the node's report does.
func TestProtectionReport_RaftLog(t *testing.T) {
	require.Nil(t, protectionReport(&protection.Report{}).RaftLog)
	for _, encrypted := range []bool{true, false} {
		got := protectionReport(&protection.Report{RaftLog: &protection.RaftLogProtection{Encrypted: encrypted}})
		require.Equal(t, &transport.RaftLogProtection{Encrypted: encrypted}, got.RaftLog)
	}
}
