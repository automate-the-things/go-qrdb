// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// claimHookBook is a bookDouble that runs onClaim before it answers a
// claim: the window in which the create's record is committed and visible
// but its platform init statement is not yet claimed.
type claimHookBook struct {
	*bookDouble
	onClaim func()
}

func (b claimHookBook) ClaimTenantInit(ctx context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	if b.onClaim != nil {
		b.onClaim()
	}
	return b.bookDouble.ClaimTenantInit(ctx, tenantID, strategy, keyRef, statement)
}

// rollbackSeams records, for each reclaim step of an undone create, the
// tenant record as it stood when the step ran, and answers each with its
// configured error.
type rollbackSeams struct {
	svc        *TenantService
	t          *testing.T
	reclaimErr error
	released   []*TenantInfo
	reclaimed  []*TenantInfo
}

func (r *rollbackSeams) recordNow(ctx context.Context, tenantID string) *TenantInfo {
	r.t.Helper()
	_, info, err := r.svc.readTenantRecord(ctx, tenantID)
	if err != nil {
		r.t.Errorf("record of %s during the rollback: %v, want it still held", tenantID, err)
		return nil
	}
	return info
}

func (r *rollbackSeams) ReleaseTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error) {
	r.released = append(r.released, r.recordNow(ctx, tenantID))
	return IdentityRelease{}, nil
}

func (r *rollbackSeams) ReclaimTenantKeyspace(ctx context.Context, tenantID string) error {
	r.reclaimed = append(r.reclaimed, r.recordNow(ctx, tenantID))
	return r.reclaimErr
}

// newClaimRollbackService is a platform-custody service whose platform claim is
// refused after onClaim runs, with r as its identity releaser and keyspace
// reclaimer.
func newClaimRollbackService(t *testing.T, r *rollbackSeams, onClaim func(*TenantService)) *TenantService {
	t.Helper()
	ents := raftEntitlements()
	ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeBarrier, quota.IsolationModeVolume)
	ents.AllowVolumeStorage = true
	ents.AllowSystemManagedBarrier = true
	var svc *TenantService
	book := claimHookBook{bookDouble: &bookDouble{err: errors.New("claim refused")}, onClaim: func() { onClaim(svc) }}
	svc, _ = newRaftService(t, WithBarrierInitBook(book), WithDefaultEntitlements(ents))
	svc.SetPlatformInitSigner(&platformSignerDouble{raw: []byte("signed")})
	r.svc, r.t = svc, t
	svc.SetIdentityReleaser(r)
	svc.SetKeyspaceReclaimer(r)
	return svc
}

// TestCreateTenant_UndoneCreateReclaimsBeforeReleasingTheID (#2330): a
// create whose platform claim is refused had its record visible meanwhile,
// so a host reconcile may have committed a role under the tenant. The
// rollback fences the record first (marked CreateUndone, so every seeder
// write guarded on the committed bytes is refused and no new seeding
// starts), reclaims the tenant's identities and keyspace while the marked
// record still holds the id, and only then removes the record.
func TestCreateTenant_UndoneCreateReclaimsBeforeReleasingTheID(t *testing.T) {
	for _, isolation := range isolatedTypes {
		t.Run(string(isolation), func(t *testing.T) {
			ctx := context.Background()
			seams := &rollbackSeams{}
			var committed []byte
			svc := newClaimRollbackService(t, seams, func(svc *TenantService) {
				// The window: the record is committed and visible; this is
				// where a host reconcile commits the first role, guarded on
				// exactly these bytes.
				info, data, err := svc.GetTenantRecord(ctx, "acme")
				if err != nil || info.CreateUndone {
					t.Fatalf("record in the claim window = (%+v, %v), want the live record", info, err)
				}
				committed = data
			})
			if _, err := svc.CreateTenant(ctx, "acme", "Acme", isolation, WithBarrierAutoUnseal(true), testFirstAdmin()); err == nil {
				t.Fatal("CreateTenant succeeded, want the refused claim")
			}
			if len(seams.released) != 1 || len(seams.reclaimed) != 1 {
				t.Fatalf("identity releases %d, keyspace reclaims %d, want one each", len(seams.released), len(seams.reclaimed))
			}
			for step, seen := range map[string]*TenantInfo{"identity release": seams.released[0], "keyspace reclaim": seams.reclaimed[0]} {
				if seen == nil || !seen.CreateUndone {
					t.Fatalf("%s ran over record %+v, want it held and marked CreateUndone", step, seen)
				}
			}
			// The fence changed the bytes a seeder write is guarded on.
			if committed == nil {
				t.Fatal("the claim window never ran")
			}
			if _, err := svc.GetTenant(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
				t.Fatalf("GetTenant after the undone create = %v, want ErrTenantNotFound", err)
			}
		})
	}
}

// TestCreateTenant_UndoneCreateKeepsIDWhenReclaimFails (#2330): a reclaim
// that fails leaves the marked record holding the id rather than release
// it over what the tenant left behind; the record still differs from the
// bytes the create committed, so a seeder guarded on those stays refused.
func TestCreateTenant_UndoneCreateKeepsIDWhenReclaimFails(t *testing.T) {
	ctx := context.Background()
	seams := &rollbackSeams{reclaimErr: errors.New("reclaim failed")}
	var committed []byte
	svc := newClaimRollbackService(t, seams, func(svc *TenantService) {
		_, data, err := svc.GetTenantRecord(ctx, "acme")
		if err != nil {
			t.Fatalf("record in the claim window: %v", err)
		}
		committed = data
	})
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationRaft, WithBarrierAutoUnseal(true), testFirstAdmin()); err == nil {
		t.Fatal("CreateTenant succeeded, want the refused claim")
	}
	info, data, err := svc.GetTenantRecord(ctx, "acme")
	if err != nil || !info.CreateUndone {
		t.Fatalf("record after a failed reclaim = (%+v, %v), want it kept, marked CreateUndone", info, err)
	}
	if bytes.Equal(data, committed) {
		t.Fatal("the kept record holds the bytes the create committed, want the fenced record")
	}
}
