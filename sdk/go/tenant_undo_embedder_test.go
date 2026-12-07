package sdk_test

import (
	"context"
	"io"
	"log/slog"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// An embedder composes a tenant service with the tenant-undo feature from
// sdk/go names alone: a created tenant is undone, and its ID is created again
// once the one serving node on the roster has acknowledged the cleanup.
func TestTenantUndo_ComposedFromSDKNames(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	strategy, err := sdk.NewSoftwareStrategy(ctx, []byte("embedder-test-passphrase"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := sdk.NewStorageBarrier(logger, sdk.NewMemoryBackend(),
		sdk.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, sdk.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	registry, err := sdk.NewBarrierRegistry(logger, system)
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}

	const node = "node-a"
	var roster sdk.TenantUndoCleanupRoster = func(context.Context) ([]string, error) {
		return []string{node}, nil
	}
	svc, err := sdk.NewServiceTenantService(sdk.NewMemoryBackend(), registry, logger,
		sdk.WithTenantNodeID(node),
		sdk.WithTenantUndoGate(func() error { return nil }),
		sdk.WithTenantUndoCleanupRoster(roster),
	)
	if err != nil {
		t.Fatalf("NewServiceTenantService: %v", err)
	}

	if _, err := svc.CreateTenant(ctx, "acme", "Acme", sdk.TenantIsolationPrefix); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := svc.UndoCreateTenant(ctx, "acme"); err != nil {
		t.Fatalf("UndoCreateTenant: %v", err)
	}
	info, err := svc.CreateTenant(ctx, "acme", "Acme Again", sdk.TenantIsolationPrefix)
	if err != nil {
		t.Fatalf("CreateTenant after undo: %v", err)
	}
	if info.Name != "Acme Again" {
		t.Fatalf("recreated tenant name = %q, want %q", info.Name, "Acme Again")
	}
}
