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
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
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
// TestPlacementStore_ReleasedPolicyRecordPlacesARecreatedTenant: deleting a
// tenant leaves its policy record empty, and a tenant created again under the
// same id has no policy: its replicas are placed, and its home is not sized by
// one, on every state machine a node can run.
func TestPlacementStore_ReleasedPolicyRecordPlacesARecreatedTenant(t *testing.T) {
	ctx := context.Background()
	for _, c := range smCells(t) {
		t.Run(c.name, func(t *testing.T) {
			p := planesOver(t, c.open(t, 1))
			n := &Node{KV: p.kv, BarrierInit: newBarrierInit(p.kv, clocktest.NewAt(platformNow))}
			admission := newReplicaAdmission(n, Infra{Host: identityHost{}})
			key := admission.RecordKey("acme")
			if err := p.kv.Put(ctx, key, []byte("signed")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			records := server.NewBarrierInitKV(p.kv)
			if err := (tenantRecordReclaimer{kv: records}).release(ctx, key); err != nil {
				t.Fatalf("release: %v", err)
			}
			if raw, found, err := records.Get(ctx, key); err != nil || !found || len(raw) != 0 {
				t.Fatalf("released record = (%q, %v, %v), want it present and empty", raw, found, err)
			}
			store, err := placement.NewStore(p.guarded, placement.WithReplicaAdmission(admission))
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}

			if has, err := store.HasAdmissionRecord(ctx, "acme"); err != nil || has {
				t.Errorf("HasAdmissionRecord = (%v, %v), want (false, nil)", has, err)
			}
			claimed, _, err := store.ClaimPlacement(ctx, &placement.Placement{
				TenantID: "acme", Database: "orders", ShardID: 1001,
				Replicas: []placement.Replica{{ReplicaID: 1, RaftAddr: "self:1", State: placement.ReplicaStateActive}},
			})
			if err != nil || !claimed {
				t.Fatalf("ClaimPlacement = (%v, %v), want the re-created tenant placed", claimed, err)
			}
		})
	}
}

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
