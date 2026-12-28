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

package lifecycle

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// identityHost is a host at self:1 whose member identity is "self", and whose
// system shard's membership cannot be read.
type identityHost struct{ service.AdminHost }

func (identityHost) RaftAddress() string  { return "self:1" }
func (identityHost) NodeIdentity() string { return "self" }
func (identityHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	return nil, errors.New("no membership")
}

// admitNone is a NodeAdmission that refuses every node and records who asked.
type admitNone struct{ asked []string }

func (a *admitNone) AdmitNode(_ context.Context, _, identity string) error {
	a.asked = append(a.asked, identity)
	return errors.New("not appraised")
}

// TestNewReplicaAdmission_DecidesByTheStoredPolicy: the admission reads the
// tenant's stored policy, verifies it against the tenant's signer anchors and
// asks about a node by its committed member identity.
func TestNewReplicaAdmission_DecidesByTheStoredPolicy(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	kv := service.NewKVService(backend.NewLocalBackend(engine.NewKVEngine(stg)), 0)
	n := &Node{KV: kv, BarrierInit: newBarrierInit(kv, clocktest.NewAt(platformNow))}
	owner, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	thumbprint, err := user.PublicKeySPKIThumbprint(owner.Public())
	if err != nil {
		t.Fatal(err)
	}
	for _, tenantID := range []string{"in", "out", "forged"} {
		if err := n.BarrierInit.Anchors.PinFirstAdmin(ctx, clusterseal.TenantBarrier(tenantID), thumbprint); err != nil {
			t.Fatalf("PinFirstAdmin: %v", err)
		}
	}
	stranger, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	admission := newReplicaAdmission(n, Infra{Host: identityHost{}})
	for _, p := range []struct {
		tenantID, node string
		signer         *ecdsa.PrivateKey
	}{{"in", "self", owner}, {"out", "other", owner}, {"forged", "self", stranger}} {
		signed, err := placementpolicy.Sign(p.signer, placementpolicy.Policy{
			Tenant: p.tenantID, Epoch: 1, IssuedAt: platformNow.Unix(), Nodes: []string{p.node},
		})
		if err != nil {
			t.Fatalf("Sign: %v", err)
		}
		raw, err := signed.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if err := kv.Put(ctx, admission.RecordKey(p.tenantID), raw); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	for _, tc := range []struct {
		tenantID, addr string
		want           placementpolicy.RefusalReason
	}{
		{"none", "self:1", ""},
		{"none", "peer:1", ""},
		{"in", "self:1", ""},
		{"in", "peer:1", placementpolicy.ReasonNoIdentity},
		{"out", "self:1", placementpolicy.ReasonNotInSet},
		{"forged", "self:1", placementpolicy.ReasonPolicyUnverified},
	} {
		requireAdmissionReason(t, admission.Admit(ctx, tc.tenantID, tc.addr), tc.want)
	}
	if admission.AnswersJoins {
		t.Error("AnswersJoins = true with no NodeAdmission")
	}

	seam := &admitNone{}
	admission = newReplicaAdmission(n, Infra{Host: identityHost{}, NodeAdmission: seam})
	requireAdmissionReason(t, admission.Admit(ctx, "none", "self:1"), placementpolicy.ReasonAdmissionRefused)
	if !admission.AnswersJoins || len(seam.asked) != 1 || seam.asked[0] != "self" {
		t.Errorf("AnswersJoins = %v, NodeAdmission asked for %v, want true and self", admission.AnswersJoins, seam.asked)
	}

	n.BarrierInit = nil
	admission = newReplicaAdmission(n, Infra{Host: identityHost{}})
	requireAdmissionReason(t, admission.Admit(ctx, "in", "self:1"), placementpolicy.ReasonPolicyUnverified)
	requireAdmissionReason(t, admission.Admit(ctx, "none", "self:1"), "")
}

// requireAdmissionReason fails unless err refuses for want, or is nil when
// want is empty.
func requireAdmissionReason(t *testing.T, err error, want placementpolicy.RefusalReason) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Errorf("Admit = %v, want nil", err)
		}
		return
	}
	var refused *placementpolicy.NodeRefusedError
	if !errors.As(err, &refused) || refused.Reason != want {
		t.Errorf("Admit = %v, want a refusal for %q", err, want)
	}
}
