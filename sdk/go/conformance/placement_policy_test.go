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

package conformance

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A tenant's signed placement policy crosses every transport identically:
// each cell pins the tenant's first admin as onboarding does, then over ONE
// transport is refused a policy naming too few nodes and one signed by
// another key, sets the admin's policy and reads it back, and is refused another
// policy at the recorded epoch. A refused policy writes nothing.

func TestPlacementPolicyConformance(t *testing.T) {
	const id = "acme"
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCell(t, tk, permission.TenantsRead, permission.TenantsUpdate,
				permission.TenantsReadCross, permission.TenantsUpdateCross)
			svc := c.node.Services()
			if _, err := svc.Tenant.CreateTenant(boundedCtx(t), id, "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(%s): %v", id, err)
			}
			admin, other := newPolicyKey(t), newPolicyKey(t)
			tp, err := user.PublicKeySPKIThumbprint(admin.Public())
			if err != nil {
				t.Fatalf("admin thumbprint: %v", err)
			}
			if err := svc.BarrierInit.Anchors.PinFirstAdmin(boundedCtx(t), clusterseal.TenantBarrier(id), tp); err != nil {
				t.Fatalf("pin first admin: %v", err)
			}
			ctx := c.callerCtx(t, tk)
			set := func(signer *ecdsa.PrivateKey, p placementpolicy.Policy) (*transport.TenantPlacementPolicy, error) {
				t.Helper()
				signed, err := placementpolicy.Sign(signer, p)
				if err != nil {
					t.Fatalf("sign: %v", err)
				}
				raw, err := signed.Marshal()
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				return c.tenants.SetTenantPlacementPolicy(ctx, &transport.SetTenantPlacementPolicyRequest{TenantID: id, Policy: raw})
			}
			assertNone := func(step string) {
				t.Helper()
				got, err := c.tenants.GetTenantPlacementPolicy(ctx, id)
				if err != nil {
					t.Fatalf("%s: %s: GetTenantPlacementPolicy: %v", tk, step, err)
				}
				if got.Found || len(got.Policy) > 0 {
					t.Fatalf("%s: %s: a policy is recorded: %s", tk, step, got.Policy)
				}
			}
			issued := time.Now().Add(-time.Minute).Unix()
			selected := placementpolicy.Policy{Tenant: id, Epoch: 1, IssuedAt: issued, Selector: map[string]string{"zone": "a"}}

			assertNone("before any set")

			named := placementpolicy.Policy{Tenant: id, Epoch: 1, IssuedAt: issued, Nodes: []string{"no-such-node"}}
			var few *transport.PlacementPolicyTooFewNodesError
			if _, err := set(admin, named); !errors.As(err, &few) {
				t.Fatalf("%s: a named set of no member = %v; want *transport.PlacementPolicyTooFewNodesError", tk, err)
			}
			assertNone("too few nodes")

			var refused *transport.PlacementPolicyRefusedError
			if _, err := set(other, selected); !errors.As(err, &refused) {
				t.Fatalf("%s: a policy signed by a key not the first admin's = %v; want *transport.PlacementPolicyRefusedError", tk, err)
			}
			assertNone("wrong signer")

			resp, err := set(admin, selected)
			if err != nil {
				t.Fatalf("%s: set the first admin's policy: %v", tk, err)
			}
			assertPlacementPolicy(t, tk, "set response", resp, id, 1)
			got, err := c.tenants.GetTenantPlacementPolicy(ctx, id)
			if err != nil {
				t.Fatalf("%s: GetTenantPlacementPolicy: %v", tk, err)
			}
			assertPlacementPolicy(t, tk, "get", got, id, 1)

			// A retry of the recorded policy, signed again, succeeds and
			// answers with the record stored -- the bytes Get returns, not the
			// retry's own signature; another policy at the recorded epoch is
			// refused.
			retried, err := set(admin, selected)
			if err != nil {
				t.Fatalf("%s: a retry of the recorded policy: %v", tk, err)
			}
			if string(retried.Policy) != string(got.Policy) {
				t.Fatalf("%s: the retry answered %s; want the stored record %s", tk, retried.Policy, got.Policy)
			}
			moved := selected
			moved.Selector = map[string]string{"zone": "b"}
			var conflict *transport.PlacementPolicyEpochConflictError
			if _, err := set(admin, moved); !errors.As(err, &conflict) {
				t.Fatalf("%s: another policy at the recorded epoch = %v; want *transport.PlacementPolicyEpochConflictError", tk, err)
			}
			got, err = c.tenants.GetTenantPlacementPolicy(ctx, id)
			if err != nil {
				t.Fatalf("%s: GetTenantPlacementPolicy after the conflict: %v", tk, err)
			}
			assertPlacementPolicy(t, tk, "after the conflict", got, id, 1)
		})
	}
}

// assertPlacementPolicy fails unless r carries tenant's signed policy at
// epoch.
func assertPlacementPolicy(t *testing.T, tk transportKind, step string, r *transport.TenantPlacementPolicy, tenantID string, epoch uint64) {
	t.Helper()
	if r == nil || !r.Found {
		t.Fatalf("%s: %s: no policy found", tk, step)
	}
	if r.TenantID != tenantID {
		t.Fatalf("%s: %s: TenantID = %q; want %q", tk, step, r.TenantID, tenantID)
	}
	p, err := placementpolicy.Parse(r.Policy)
	if err != nil {
		t.Fatalf("%s: %s: parse the returned policy: %v", tk, step, err)
	}
	if p.Tenant != tenantID || p.Epoch != epoch || len(p.Signature) == 0 {
		t.Fatalf("%s: %s: policy = tenant %q epoch %d signed %t; want %q epoch %d signed", tk, step, p.Tenant, p.Epoch, len(p.Signature) > 0, tenantID, epoch)
	}
}

func newPolicyKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return k
}
