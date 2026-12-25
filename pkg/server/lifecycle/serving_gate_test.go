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

package lifecycle

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

const (
	gateSelf  = "10.0.0.2:7000"
	gateOther = "10.0.0.1:7000"
)

var (
	gateSelfIdentity  = "spki:" + strings.Repeat("22", 32)
	gateOtherIdentity = "spki:" + strings.Repeat("11", 32)
)

// memberHostDouble is a cluster member's host: its own identity, and a
// committed membership holding both nodes, or err.
type memberHostDouble struct{ err error }

var _ service.MemberIdentityHost = memberHostDouble{}

func (memberHostDouble) NodeIdentity() string { return gateSelfIdentity }

func (h memberHostDouble) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	if h.err != nil {
		return nil, h.err
	}
	return &quicraft.Membership{
		Nodes:      map[uint64]string{1: gateOther, 2: gateSelf},
		Identities: map[uint64]string{1: gateOtherIdentity, 2: gateSelfIdentity},
	}, nil
}

// claimPolicy signs p for tenantID's first epoch with owner and records it.
func claimPolicy(t *testing.T, bi *BarrierInit, owner *ecdsa.PrivateKey, tenantID string, p placementpolicy.Policy) {
	t.Helper()
	p.Tenant, p.Epoch, p.IssuedAt, p.Algorithm = tenantID, 1, platformNow.Unix(), placementpolicy.AlgorithmECDSASHA256
	signed, err := placementpolicy.Sign(owner, p)
	if err != nil {
		t.Fatalf("Sign policy: %v", err)
	}
	trust, err := statementTrust{bi}.PolicyTrust(t.Context(), tenantID)
	if err != nil {
		t.Fatalf("PolicyTrust: %v", err)
	}
	if err := placementpolicy.NewBook(bi.KV, nil).Claim(t.Context(), signed, trust); err != nil {
		t.Fatalf("Claim policy: %v", err)
	}
}

// TestBarrierInit_RefusedNodeIsNotInitialised pins that a node outside the
// tenant's signed serving set neither initializes the tenant's key nor is
// armed with its unseal-key verifier, though placement still names it, and
// that a node in the set is initialized from the same statement.
func TestBarrierInit_RefusedNodeIsNotInitialised(t *testing.T) {
	ctx := t.Context()
	statements := []barrierinit.InitStatement{
		{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 1, StrategyID: "test-kms", KeyRef: "kms://owner-key"},
		{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 1, StrategyID: seal.StrategyShamir, Threshold: 2,
			Roster: []byte("roster"), UnsealKeyCheck: []byte("check")},
	}
	for name, tc := range map[string]struct {
		set      string
		admitted bool
	}{
		"outside the set": {gateOtherIdentity, false},
		"in the set":      {gateSelfIdentity, true},
	} {
		t.Run(name, func(t *testing.T) {
			bi, _, owner := newOwnedBarrierInit(t, "acme")
			self := &selfIniterDouble{}
			bi.selfInit, bi.members = self, memberHostDouble{}
			claimPolicy(t, bi, owner, "acme", placementpolicy.Policy{Nodes: []string{tc.set}})
			w := &barrierInitWatch{init: bi, self: gateSelf, placements: &placementsDouble{
				byTenant: map[string][]*placement.Placement{"acme": {placedOn(gateOther, gateSelf)}},
			}}
			if placed, err := w.serves(ctx, clusterseal.TenantBarrier("acme")); err != nil || !placed {
				t.Fatalf("serves = %v, %v; want placement to name this node", placed, err)
			}
			for _, s := range statements {
				if err := w.handle(ctx, s); errors.Is(err, placementpolicy.ErrNodeRefused) == tc.admitted {
					t.Fatalf("handle(%s) = %v, admitted want %v", s.StrategyID, err, tc.admitted)
				}
			}
			if got := len(self.calls) == 1 && len(self.arms) == 1; got != tc.admitted {
				t.Fatalf("self-inits = %+v, arms = %+v, admitted want %v", self.calls, self.arms, tc.admitted)
			}
			if !tc.admitted && len(self.calls)+len(self.arms) != 0 {
				t.Fatalf("refused node: self-inits = %+v, arms = %+v, want none", self.calls, self.arms)
			}
		})
	}
}

// TestServingGate_AdmitReplica covers the gate's answers on other nodes and
// on the policies whose seams do not reach it, all of which refuse.
func TestServingGate_AdmitReplica(t *testing.T) {
	unavailable := errors.New("no leader")
	for name, tc := range map[string]struct {
		policy   *placementpolicy.Policy
		host     service.MemberIdentityHost
		reason   placementpolicy.RefusalReason
		attested bool
		wraps    error
	}{
		"no policy":            {host: memberHostDouble{err: unavailable}},
		"named by commitment":  {policy: &placementpolicy.Policy{Nodes: []string{gateOtherIdentity}}, host: memberHostDouble{}},
		"not named":            {policy: &placementpolicy.Policy{Nodes: []string{gateSelfIdentity}}, host: memberHostDouble{}, reason: placementpolicy.ReasonNotInSet},
		"identity unreadable":  {policy: &placementpolicy.Policy{Nodes: []string{gateOtherIdentity}}, host: memberHostDouble{err: unavailable}, reason: placementpolicy.ReasonNoIdentity, wraps: unavailable},
		"no host":              {policy: &placementpolicy.Policy{Nodes: []string{gateOtherIdentity}}, reason: placementpolicy.ReasonNoIdentity},
		"selector":             {policy: &placementpolicy.Policy{Selector: map[string]string{"region": "eu"}}, host: memberHostDouble{}, reason: placementpolicy.ReasonNoAttributeSource},
		"attestation required": {policy: &placementpolicy.Policy{Nodes: []string{gateOtherIdentity}, RequireAttestation: true}, host: memberHostDouble{}, reason: placementpolicy.ReasonNoAdmission, attested: true},
	} {
		t.Run(name, func(t *testing.T) {
			bi, _, owner := newOwnedBarrierInit(t, "acme")
			bi.members = tc.host
			if tc.policy != nil {
				claimPolicy(t, bi, owner, "acme", *tc.policy)
			}
			attested, err := bi.admission(gateSelf).AdmitReplica(t.Context(), "acme", 1,
				placement.Replica{ReplicaID: 1, NodeID: gateOther, RaftAddr: gateOther})
			if attested != tc.attested {
				t.Fatalf("attested = %v, want %v", attested, tc.attested)
			}
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("AdmitReplica = %v, want admitted", err)
				}
				return
			}
			var refusal *placementpolicy.NodeRefusedError
			if !errors.As(err, &refusal) || refusal.Reason != tc.reason {
				t.Fatalf("AdmitReplica = %v, want reason %q", err, tc.reason)
			}
			if tc.wraps != nil && !errors.Is(err, tc.wraps) {
				t.Fatalf("AdmitReplica = %v, want it to say why: %v", err, tc.wraps)
			}
		})
	}
}

// TestBarrierInit_AdmissionWithoutPolicyRecords pins that a node holding no
// policy records has no gate, rather than a typed nil that would be asked.
func TestBarrierInit_AdmissionWithoutPolicyRecords(t *testing.T) {
	var none *BarrierInit
	if none.admission(gateSelf) != nil || (&BarrierInit{}).admission(gateSelf) != nil {
		t.Fatal("a node with no policy records has a gate")
	}
}
