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

package tenant

import (
	"context"
	"errors"
	"slices"
	"testing"
)

var errRevokeFault = errors.New("revoke fault")

// recordingRevoker records each call in log and fails the first fails calls.
type recordingRevoker struct {
	log   *[]string
	fails int
	calls []string
}

func (r *recordingRevoker) RevokeTenantCredentials(_ context.Context, tenantID string) error {
	r.calls = append(r.calls, tenantID)
	*r.log = append(*r.log, "revoke")
	if r.fails > 0 {
		r.fails--
		return errRevokeFault
	}
	return nil
}

// orderedReleaser records in log when the identities are released.
type orderedReleaser struct {
	inner IdentityReleaser
	log   *[]string
}

func (o orderedReleaser) RemoveTenantClaims(ctx context.Context, tenantID string) error {
	*o.log = append(*o.log, "release")
	return o.inner.RemoveTenantClaims(ctx, tenantID)
}

func wireRevoker(t *testing.T, f *teardownFixture, fails int) (*recordingRevoker, *[]string) {
	t.Helper()
	wiring, ok := f.svc.(CredentialTeardownWiring)
	if !ok {
		t.Fatalf("%T does not take a credential revoker", f.svc)
	}
	log := &[]string{}
	rev := &recordingRevoker{log: log, fails: fails}
	wiring.SetCredentialRevoker(rev)
	f.svc.SetIdentityReleaser(orderedReleaser{inner: f.index.(IdentityReleaser), log: log})
	return rev, log
}

// The revoker runs on the delete, before the identities are released.
func TestDeleteTenant_RevokesCredentialsBeforeReleasingIdentities(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			rev, log := wireRevoker(t, f, 0)
			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			if !slices.Equal(rev.calls, []string{"acme"}) {
				t.Fatalf("revoker calls = %v, want [acme]", rev.calls)
			}
			if !slices.Equal(*log, []string{"revoke", "release"}) {
				t.Fatalf("teardown order = %v, want [revoke release]", *log)
			}
			f.assertNoIdentityOfAcme(t, ctx)
			f.assertKept(t, ctx)
		})
	}
}

// A failing revoker fails the delete closed: nothing is released, nothing
// audited, the tenant is not live; the re-issued delete runs the revoker
// again and completes.
func TestDeleteTenant_CredentialRevocationFailsClosedAndReissueCompletes(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			rev, log := wireRevoker(t, f, 1)

			err := f.svc.DeleteTenant(ctx, "acme")
			var te *TeardownError
			if !errors.As(err, &te) || te.TenantID != "acme" {
				t.Fatalf("DeleteTenant with a failing revoker = %v, want *TeardownError", err)
			}
			var ce *CredentialRevocationError
			if !errors.As(err, &ce) || !errors.Is(err, errRevokeFault) {
				t.Fatalf("DeleteTenant error %v does not carry the revocation failure", err)
			}
			if slices.Contains(*log, "release") {
				t.Fatalf("identities released after a failed revocation: %v", *log)
			}
			if len(f.auditor.calls) != 0 {
				t.Fatalf("an incomplete delete was audited: %+v", f.auditor.calls)
			}
			if info, gerr := f.svc.GetTenant(ctx, "acme"); gerr == nil && info.Status.IsActive() {
				t.Fatalf("tenant live after a failed delete: %+v", info)
			}
			tombstoned, terr := f.svc.(TombstoneChecker).TenantTombstoned(ctx, "acme")
			if terr != nil || !tombstoned {
				t.Fatalf("TenantTombstoned = %v, %v; want true", tombstoned, terr)
			}

			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("re-issued DeleteTenant: %v", err)
			}
			if !slices.Equal(rev.calls, []string{"acme", "acme"}) {
				t.Fatalf("revoker calls = %v, want it run again on the re-issue", rev.calls)
			}
			f.assertNoIdentityOfAcme(t, ctx)
			f.assertKept(t, ctx)
		})
	}
}

// A nil revoker is no revoker.
func TestDeleteTenant_NilCredentialRevokerIsNoop(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			f := newTeardownFixture(t, ctx, build(t), false, true)
			f.svc.(CredentialTeardownWiring).SetCredentialRevoker(nil)
			if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
		})
	}
}
