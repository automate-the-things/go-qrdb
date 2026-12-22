// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// recoveryVerbCalls drives every tenant recovery verb against tenantID.
func recoveryVerbCalls(svc *TenantService, ctx context.Context, tenantID string) map[string]func() error {
	return map[string]func() error{
		"register": func() error {
			_, err := svc.TenantBarrierRecoveryOfficerRegister(ctx, tenantID, &ceremony.RegisterOfficerRequest{Username: "rec-1", Role: seal.RoleCustodian})
			return err
		},
		"list": func() error {
			_, err := svc.TenantBarrierRecoveryOfficerList(ctx, tenantID)
			return err
		},
		"claim-begin": func() error {
			_, err := svc.TenantBarrierRecoveryShareClaimBegin(ctx, tenantID, "rec-1", "thumb")
			return err
		},
		"claim-complete": func() error {
			_, err := svc.TenantBarrierRecoveryShareClaimComplete(ctx, tenantID, "rec-1", "00", []byte("sig"), "thumb")
			return err
		},
		"generate": func() error {
			_, err := svc.TenantBarrierRecoveryGenerate(ctx, tenantID, 2, "")
			return err
		},
	}
}

// TestTenantBarrierRecovery_RefusesWithoutTenantID pins that every recovery
// verb refuses an empty tenant ID before it reaches a ceremony.
func TestTenantBarrierRecovery_RefusesWithoutTenantID(t *testing.T) {
	svc := newHolderTenantService(t)
	for name, call := range recoveryVerbCalls(svc, tenantAdminCtx("acme"), "") {
		if err := call(); !errors.Is(err, ErrEmptyTenantID) {
			t.Errorf("%s with no tenant = %v, want ErrEmptyTenantID", name, err)
		}
	}
}

// TestTenantBarrierRecovery_RefusesOutOfScope pins that a caller scoped to
// another tenant reaches no tenant's recovery domain.
func TestTenantBarrierRecovery_RefusesOutOfScope(t *testing.T) {
	svc := newHolderTenantService(t)
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	for name, call := range recoveryVerbCalls(svc, tenantAdminCtx("other"), "acme") {
		if err := call(); err == nil {
			t.Errorf("%s from another tenant's scope succeeded", name)
		}
	}
}

// TestTenantBarrierRecovery_RefusesUnknownTenant pins that a tenant that
// does not exist is refused by every recovery verb.
func TestTenantBarrierRecovery_RefusesUnknownTenant(t *testing.T) {
	svc := newHolderTenantService(t)
	for name, call := range recoveryVerbCalls(svc, tenantAdminCtx("ghost"), "ghost") {
		if err := call(); err == nil {
			t.Errorf("%s on an unknown tenant succeeded", name)
		}
	}
}

// TestTenantBarrierRecovery_RefusesWithoutHolderDeps pins that a node with
// no holder CA configured refuses every recovery verb as a BarrierError
// carrying ErrCeremonyDistributorNotConfigured.
func TestTenantBarrierRecovery_RefusesWithoutHolderDeps(t *testing.T) {
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	for name, call := range recoveryVerbCalls(svc, tenantAdminCtx("acme"), "acme") {
		err := call()
		var berr *BarrierError
		if !errors.As(err, &berr) || !errors.Is(err, seal.ErrCeremonyDistributorNotConfigured) {
			t.Errorf("%s without holder deps = %v, want a BarrierError for ErrCeremonyDistributorNotConfigured", name, err)
		}
	}
}

// TestTenantBarrierRecovery_CeremonyRefusals pins that the recovery
// ceremony's own refusals come back as a BarrierError naming the tenant: a
// missing registration request, a holder with no CSR, a share claim for a
// holder that is not enrolled, and recovery keys generated before any
// recovery holder enrolled.
func TestTenantBarrierRecovery_CeremonyRefusals(t *testing.T) {
	const tenantID = "acme"
	svc := newHolderTenantService(t)
	ctx := tenantAdminCtx(tenantID)
	if _, err := svc.CreateTenant(context.Background(), tenantID, "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	shamirTenantWithClaimedHolders(t, svc, ctx, tenantID, []*tenantHolder{newTenantHolder(t, "alice"), newTenantHolder(t, "bob")})

	refusals := map[string]func() error{
		"register-nil": func() error {
			_, err := svc.TenantBarrierRecoveryOfficerRegister(ctx, tenantID, nil)
			return err
		},
		"register-no-csr": func() error {
			_, err := svc.TenantBarrierRecoveryOfficerRegister(ctx, tenantID, &ceremony.RegisterOfficerRequest{Username: "rec-1", Role: seal.RoleCustodian})
			return err
		},
		"claim-begin-unknown": func() error {
			_, err := svc.TenantBarrierRecoveryShareClaimBegin(ctx, tenantID, "nobody", "thumb")
			return err
		},
		"claim-complete-unknown": func() error {
			_, err := svc.TenantBarrierRecoveryShareClaimComplete(ctx, tenantID, "nobody", "00", []byte("sig"), "thumb")
			return err
		},
		"generate-no-recovery-holders": func() error {
			_, err := svc.TenantBarrierRecoveryGenerate(ctx, tenantID, 2, "")
			return err
		},
	}
	for name, call := range refusals {
		err := call()
		var berr *BarrierError
		if !errors.As(err, &berr) || berr.TenantID != tenantID {
			t.Errorf("%s = %v, want a BarrierError for %s", name, err, tenantID)
		}
	}
	if list, err := svc.TenantBarrierRecoveryOfficerList(ctx, tenantID); err != nil || len(list) != 0 {
		t.Errorf("RecoveryOfficerList after refusals = %v, %v; want none enrolled", list, err)
	}
}

// TestRecoveryHolders pins the capability lookup: the full tenant service
// carries the recovery verbs, a service without them is refused.
func TestRecoveryHolders(t *testing.T) {
	if rh, err := RecoveryHolders(newHolderTenantService(t)); err != nil || rh == nil {
		t.Errorf("RecoveryHolders(TenantService) = %v, %v", rh, err)
	}
	kv, err := NewKVTenantService(newMemKVStore(), testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := RecoveryHolders(kv); !errors.Is(err, ErrBarrierNotEnabled) {
		t.Errorf("RecoveryHolders(KV service) = %v, want ErrBarrierNotEnabled", err)
	}
}
