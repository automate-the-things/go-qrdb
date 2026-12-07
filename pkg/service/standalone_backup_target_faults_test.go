package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// bareUnits hides every method of a unit provider beyond the interface, so
// the service holds no tenant keys through it.
type bareUnits struct{ StandaloneUnitProvider }

func TestLocalUnitProvider_RestoreTargetFaults(t *testing.T) {
	ctx := context.Background()
	failing := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	fresh := BackupUnit{Kind: BackupUnitTenant, TenantID: "fresh"}

	p := NewLocalUnitProvider(openFence(), failing, "")
	if err := p.RestoreUnit(ctx, acme, []byte{0x05}); err == nil {
		t.Fatal("RestoreUnit took malformed unit parts")
	}
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.Is(err, errCaptureFault) {
		t.Fatalf("RestoreUnit = %v, want the sources fault", err)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the sources fault", err)
	}

	// A tenant already on the target whose databases sat in the shared
	// store does not take a unit captured from a tenant of its own host.
	shared := tenantSource("acme", memory.NewStorage())
	shared.Unit.SharedStore = true
	p = NewLocalUnitProvider(openFence(), fixedSources(shared), "")
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit across store kinds = %v, want *RestoreTargetNotEmptyError", err)
	}
	var nf *BackupUnitNotFoundError
	if err := p.RestoreUnit(ctx, BackupUnit{Kind: BackupUnitSystem}, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &nf) {
		t.Fatalf("RestoreUnit of a unit the sources lack = %v, want *BackupUnitNotFoundError", err)
	}

	// A unit the restore would create is checked against the node's claims.
	var claimed []string
	p = NewLocalUnitProvider(openFence(), fixedSources(), "").WithClaimCheck(func(_ context.Context, u BackupUnit) error {
		claimed = append(claimed, u.TenantID)
		if u.TenantID == "acme" {
			return errCaptureFault
		}
		return nil
	})
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh}, false); err != nil || len(claimed) != 1 {
		t.Fatalf("CheckRestoreTargets of a free id = %v (claims %v)", err, claimed)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh, acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets of a claimed id = %v, want the claim's refusal", err)
	}

	// An existing shard unit whose scope cannot be checked is refused.
	src := tenantSource("acme", nil)
	src.Shard = loadShard{emptyErr: errCaptureFault}
	p = NewLocalUnitProvider(openFence(), fixedSources(src), "")
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the scope fault", err)
	}
}

func TestLocalUnitProvider_RestoreAuditRefusals(t *testing.T) {
	ctx := context.Background()
	p := NewLocalUnitProvider(openFence(), fixedSources(), "")
	if err := p.RestoreAudit(ctx, nil); err != nil {
		t.Fatalf("RestoreAudit of no trail = %v", err)
	}
	var re *BackupRestoreError
	if err := p.RestoreAudit(ctx, []byte("trail")); !errors.As(err, &re) {
		t.Fatalf("RestoreAudit on a node without a trail = %v, want *BackupRestoreError", err)
	}
	p = NewLocalUnitProvider(openFence(), fixedSources(), filepath.Join(t.TempDir(), "audit.trail"))
	if err := p.RestoreAudit(ctx, []byte("trail")); err != nil {
		t.Fatalf("RestoreAudit = %v", err)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreAudit(ctx, []byte("again")); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreAudit over a trail = %v, want *RestoreTargetNotEmptyError", err)
	}
}

func TestBackupService_TenantUnitKeyRefusals(t *testing.T) {
	ctx := context.Background()
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	service := func(keys TenantUnitKeyFunc) *BackupService {
		p := NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
		if keys != nil {
			p = p.WithTenantKeys(keys)
		}
		return mustNewBackupService(t, nil, WithStandaloneUnits(p)).(*BackupService)
	}
	mu := backupManifestUnit{Kind: BackupUnitTenant, TenantID: "acme", WrappedDEK: make([]byte, dekLength)}
	var ku *BackupTenantKeyUnavailableError

	bare := mustNewBackupService(t, nil, WithStandaloneUnits(bareUnits{NewLocalUnitProvider(openFence(), fixedSources(), "")})).(*BackupService)
	if key, err := bare.tenantUnitKey(ctx, "acme"); key != nil || err != nil {
		t.Fatalf("tenantUnitKey without tenant keys = %v, %v", key, err)
	}

	for name, keys := range map[string]TenantUnitKeyFunc{
		"lookup fails": func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault },
		"unavailable": func(context.Context, string) (*TenantUnitKey, error) {
			return nil, &BackupTenantKeyUnavailableError{TenantID: "acme"}
		},
		"no unwrap": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident}, nil
		},
		"unwrap fails": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, nil
		},
		"unwrapped key is no AES key": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return []byte("short"), nil }}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			if gcm, err := service(keys).openTenantUnitKey(ctx, mu); gcm != nil || !errors.As(err, &ku) || ku.TenantID != "acme" {
				t.Fatalf("openTenantUnitKey = %v, %v; want *BackupTenantKeyUnavailableError", gcm, err)
			}
		})
	}
	strict := func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: ident}, nil
	}
	if gcm, err := service(strict).openTenantUnitKey(ctx, mu); err != nil || gcm == nil {
		t.Fatalf("openTenantUnitKey = %v, %v", gcm, err)
	}

	if _, err := tenantEnvelope(&TenantUnitKey{Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, "acme"); !errors.As(err, &ku) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("tenantEnvelope with a failing wrap = %v", err)
	}

	// A plaintext backup is checked against every tenant it selects.
	lookupFails := func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault }
	if err := service(lookupFails).refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ku) {
		t.Fatalf("refuseStrictPlaintext with a failing key lookup = %v", err)
	}
	var nf *BackupUnitNotFoundError
	if err := service(strict).refuseStrictPlaintext(ctx, BackupOptions{Tenants: []string{"nobody"}}); !errors.As(err, &nf) {
		t.Fatalf("refuseStrictPlaintext of an unknown tenant = %v", err)
	}
	failing := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(failing)).(*BackupService)
	var ce *BackupCreateError
	if err := svc.refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("refuseStrictPlaintext when the units cannot be listed = %v", err)
	}
}
