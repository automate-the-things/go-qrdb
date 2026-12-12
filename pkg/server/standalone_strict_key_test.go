package server

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// isolationCatalog is a tenant catalog that also resolves isolation, as the
// standalone tenant service does.
type isolationCatalog struct {
	*memTenantCatalog
	floor    tenant.ClusterIsolationPolicy
	policies map[string]tenant.TenantIsolationPolicy
}

func (c *isolationCatalog) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	p, ok := c.policies[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, IsolationPolicy: p}, nil
}

func (c *isolationCatalog) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return c.floor, nil
}

// TestStandaloneTenantBackup_StrictTenantKeyIsItsBarrier: a strict tenant's
// backup unit key is its own tenant barrier (DS-11434). A tenant that is not
// strict, or that the node does not hold, has none; a strict tenant whose
// barrier is sealed or absent refuses with the typed error.
func TestStandaloneTenantBackup_StrictTenantKeyIsItsBarrier(t *testing.T) {
	ctx := context.Background()
	units, _, reg := barrierTenantNode(t)
	for _, id := range []string{"acme", "globex"} {
		if _, err := reg.RegisterBarrierTenant(ctx, id, true); err != nil {
			t.Fatalf("RegisterBarrierTenant %s: %v", id, err)
		}
		if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant %s: %v", id, err)
		}
	}
	cat := &isolationCatalog{
		memTenantCatalog: newMemTenantCatalog(),
		policies: map[string]tenant.TenantIsolationPolicy{
			"acme":   tenant.TenantIsolationPolicyStrict,
			"globex": tenant.TenantIsolationPolicyInherit,
			"orphan": tenant.TenantIsolationPolicyStrict,
		},
	}
	units.AttachCatalog(cat)
	provider := units.Provider("")

	key, err := provider.TenantKey(ctx, "acme")
	if err != nil || key == nil {
		t.Fatalf("strict tenant key = %v, %v; want its barrier", key, err)
	}
	if !strings.HasPrefix(key.KeyID, "acme/") {
		t.Fatalf("KeyID = %q, want it to name the tenant", key.KeyID)
	}
	dek := bytes.Repeat([]byte{7}, 32)
	wrapped, err := key.Wrap(dek)
	if err != nil || bytes.Contains(wrapped, dek) {
		t.Fatalf("Wrap = %x, %v; want the DEK sealed", wrapped, err)
	}
	if got, err := key.Unwrap(wrapped); err != nil || !bytes.Equal(got, dek) {
		t.Fatalf("Unwrap = %x, %v; want the DEK back", got, err)
	}
	// Another tenant's barrier does not open it.
	cat.floor = tenant.ClusterIsolationPolicyStrict
	other, err := provider.TenantKey(ctx, "globex")
	if err != nil || other == nil {
		t.Fatalf("strict-floor tenant key = %v, %v; want its barrier", other, err)
	}
	if _, err := other.Unwrap(wrapped); err == nil {
		t.Fatal("globex's barrier opened acme's unit DEK")
	}
	cat.floor = ""

	for _, id := range []string{"globex", "ghost"} {
		if k, err := provider.TenantKey(ctx, id); err != nil || k != nil {
			t.Fatalf("%s key = %v, %v; want none", id, k, err)
		}
	}
	var unavailable *service.BackupTenantKeyUnavailableError
	if _, err := provider.TenantKey(ctx, "orphan"); !errors.As(err, &unavailable) {
		t.Fatalf("strict tenant with no barrier = %v, want *BackupTenantKeyUnavailableError", err)
	}
	if err := reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, err := provider.TenantKey(ctx, "acme"); !errors.As(err, &unavailable) || unavailable.TenantID != "acme" {
		t.Fatalf("sealed strict tenant = %v, want *BackupTenantKeyUnavailableError", err)
	}
}
