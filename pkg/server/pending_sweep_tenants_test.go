package server

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// listingTenantService lists infos, or fails with err.
type listingTenantService struct {
	tenant.TenantServicer
	infos []tenant.TenantInfo
	err   error
}

func (s listingTenantService) ListTenants(context.Context) ([]tenant.TenantInfo, error) {
	return s.infos, s.err
}

func TestPendingSweepTenants_SystemOnlyWithoutATenantService(t *testing.T) {
	ids, err := (&Server{}).pendingSweepTenants(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{tenantid.System}, ids)
}

func TestPendingSweepTenants_SystemThenEveryRegisteredTenantOnce(t *testing.T) {
	s := &Server{}
	s.opts.tenantSvc = listingTenantService{infos: []tenant.TenantInfo{
		{ID: "acme"}, {ID: ""}, {ID: tenantid.System}, {ID: "globex"},
	}}
	ids, err := s.pendingSweepTenants(context.Background())
	require.NoError(t, err)
	// The system tenant is swept once, and a record without an id is skipped.
	assert.Equal(t, []string{tenantid.System, "acme", "globex"}, ids)
}

func TestPendingSweepTenants_ListFailureStillSweepsTheSystemTenant(t *testing.T) {
	boom := errors.New("tenant list unavailable")
	s := &Server{}
	s.opts.tenantSvc = listingTenantService{err: boom}
	ids, err := s.pendingSweepTenants(context.Background())
	require.ErrorIs(t, err, boom)
	assert.Equal(t, []string{tenantid.System}, ids)
}
