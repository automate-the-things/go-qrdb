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

package clusterenroll

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
)

// joinWithToken admits the node at ledgerAddrTwo as replica 2 on a token
// minted with systemNode.
func joinWithToken(t *testing.T, provider cakey.Provider, store kvstore.AtomicKVStore, systemNode bool) {
	t.Helper()
	token, _, err := MintJoinToken(context.Background(), store, testTrustDomain, ledgerAddrTwo, 0, systemNode)
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	_, csrDER := buildMatchingJoinCSR(t, nodeURI)
	resp := HandleJoinRequest(context.Background(), provider, store, testTrustDomain, &JoinRequest{
		Token: token, CSRDER: csrDER, NodeURI: nodeURI, ReplicaID: 2, ReleaseVersion: joinerRelease(),
	}, nil)
	if resp.Error != "" {
		t.Fatalf("join refused: %s", resp.Error)
	}
}

// joinWithApproval admits the node at ledgerAddrTwo as replica 2 on an
// approval given with systemNode.
func joinWithApproval(t *testing.T, provider cakey.Provider, store kvstore.AtomicKVStore, systemNode bool) {
	t.Helper()
	ctx := context.Background()
	csr, _ := ledgerCSR(t, ledgerAddrTwo)
	req := &JoinRequest{
		CSRDER: csr.Raw, NodeURI: spiffe.NodeURI(testTrustDomain, ledgerAddrTwo), ReplicaID: 2, ReleaseVersion: joinerRelease(),
	}
	queued := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, nil)
	if !queued.Pending {
		t.Fatalf("reply to an undecided request = %+v, want pending", queued)
	}
	if _, err := ApproveJoinRequest(ctx, store, testTrustDomain, queued.RequestID, ledgerAddrTwo, "operator-1", systemNode); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}
	if resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, nil); resp.Error != "" || len(resp.CertPEM) == 0 {
		t.Fatalf("delivery = %+v, want a leaf", resp)
	}
}

func TestJoinLedger_SystemNodeOnlyFromTheAdministrator(t *testing.T) {
	provider := newTestClusterCAProvider(t)
	for _, admission := range []struct {
		name string
		join func(*testing.T, cakey.Provider, kvstore.AtomicKVStore, bool)
	}{
		{"token", joinWithToken},
		{"approval", joinWithApproval},
	} {
		for _, said := range []bool{true, false} {
			t.Run(admission.name, func(t *testing.T) {
				store := kvstore.NewMemoryKVStore()
				admission.join(t, provider, store, said)
				if got := readLedger(t, store, ledgerAddrTwo).SystemNode; got != said {
					t.Fatalf("system_node = %v after an admission that said %v", got, said)
				}
			})
		}
	}

	t.Run("said of an admitted node later", func(t *testing.T) {
		ctx := context.Background()
		store := kvstore.NewMemoryKVStore()
		joinWithToken(t, provider, store, false)
		before := readLedger(t, store, ledgerAddrTwo)
		ledger := NewMemberLedger(store, testTrustDomain)

		for _, said := range []bool{true, true, false} {
			nodeURI, recorded, err := ledger.SetSystemNode(ctx, 2, said, nil)
			if err != nil || !recorded || nodeURI != spiffe.NodeURI(testTrustDomain, ledgerAddrTwo) {
				t.Fatalf("SetSystemNode(%v) = %q, %v, %v; want the node's URI, recorded", said, nodeURI, recorded, err)
			}
			want := before
			want.SystemNode = said
			if got := readLedger(t, store, ledgerAddrTwo); got != want {
				t.Fatalf("record = %+v, want %+v", got, want)
			}
		}
	})

	t.Run("member add says nothing about it", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := recordAdded(context.Background(), store, 2, ledgerAddrTwo, ledgerIdentity(t)); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		if readLedger(t, store, ledgerAddrTwo).SystemNode {
			t.Fatal("member add recorded a system node")
		}
	})
}

func TestJoinLedger_RecordWithoutTheMarkIsNoSystemNode(t *testing.T) {
	for name, value := range map[string]string{
		"timestamp":              "2026-01-02T03:04:05Z",
		"envelope with a number": admittedValuePrefix + `{"admitted_at":"2026-01-02T03:04:05Z","replica_id":2,"identity":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			rec, ok := parseAdmitted([]byte(value))
			if !ok {
				t.Fatalf("parseAdmitted(%q) = not admitted", value)
			}
			if rec.SystemNode {
				t.Fatalf("parseAdmitted(%q) is a system node", value)
			}
		})
	}
	marked, ok := parseAdmitted([]byte(admittedValuePrefix + `{"admitted_at":"2026-01-02T03:04:05Z","system_node":true}`))
	if !ok || !marked.SystemNode {
		t.Fatalf("a record with system_node reads as %+v (admitted %v), want a system node", marked, ok)
	}
}

func TestJoinLedger_SigningRequestCannotCarryTheMark(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)
	nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)

	// ask is what a node sends that says the mark of itself.
	ask := func(t *testing.T, token string, csrDER []byte) *JoinRequest {
		t.Helper()
		plain, err := json.Marshal(&JoinRequest{
			Token: token, CSRDER: csrDER, NodeURI: nodeURI, ReplicaID: 2, ReleaseVersion: joinerRelease(),
		})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		var wire map[string]any
		if err := json.Unmarshal(plain, &wire); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		wire["system_node"], wire["SystemNode"] = true, true
		data, err := json.Marshal(wire)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		var req JoinRequest
		if err := json.Unmarshal(data, &req); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		return &req
	}

	t.Run("token", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		token, _, err := MintJoinToken(ctx, store, testTrustDomain, ledgerAddrTwo, 0, false)
		if err != nil {
			t.Fatalf("MintJoinToken: %v", err)
		}
		_, csrDER := buildMatchingJoinCSR(t, nodeURI)
		if resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, ask(t, token, csrDER), nil); resp.Error != "" {
			t.Fatalf("join refused: %s", resp.Error)
		}
		if readLedger(t, store, ledgerAddrTwo).SystemNode {
			t.Fatal("the node made itself a system node")
		}
	})

	t.Run("approval", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		_, csrDER := buildMatchingJoinCSR(t, nodeURI)
		req := ask(t, "", csrDER)
		queued := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, nil)
		if !queued.Pending {
			t.Fatalf("reply to an undecided request = %+v, want pending", queued)
		}
		if _, err := ApproveJoinRequest(ctx, store, testTrustDomain, queued.RequestID, ledgerAddrTwo, "operator-1", false); err != nil {
			t.Fatalf("ApproveJoinRequest: %v", err)
		}
		if resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, nil); resp.Error != "" || len(resp.CertPEM) == 0 {
			t.Fatalf("delivery = %+v, want a leaf", resp)
		}
		if readLedger(t, store, ledgerAddrTwo).SystemNode {
			t.Fatal("the node made itself a system node")
		}
	})
}

// A renewal keeps the mark of a member that comes back with its own key, and
// of nobody else.
func TestJoinLedger_RenewalKeepsAMembersMark(t *testing.T) {
	provider := newTestClusterCAProvider(t)
	nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	csr, identity := ledgerCSR(t, ledgerAddrTwo)

	for name, tc := range map[string]struct {
		recorded string
		members  map[uint64]string
		want     bool
	}{
		"a member's own key":       {identity, map[uint64]string{2: identity}, true},
		"a key that is no member":  {identity, map[uint64]string{3: ledgerIdentity(t)}, false},
		"another key at the place": {ledgerIdentity(t), map[uint64]string{2: identity}, false},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			lapsed := encodeAdmittedRecord(admittedRecord{
				NotAfter: time.Now().Add(-time.Hour), Serial: "1", ReplicaID: 2, Identity: tc.recorded, SystemNode: true,
			})
			if err := store.Put(context.Background(), joinIdentityPrefix+nodeURI, lapsed); err != nil {
				t.Fatalf("Put: %v", err)
			}
			resp := issueAndAdmit(context.Background(), provider, store, nodeURI, csr, 2, nil, joinerRelease(), false, &fakeMemberSource{members: tc.members})
			if resp.Error != "" {
				t.Fatalf("renewal refused: %s", resp.Error)
			}
			if got := readLedger(t, store, ledgerAddrTwo).SystemNode; got != tc.want {
				t.Fatalf("system_node after the renewal = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSetSystemNode_NoStandingAdmission(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)

	for name, tc := range map[string]struct {
		prepare func(*testing.T, kvstore.AtomicKVStore) *memberidentity.Membership
	}{
		"never admitted": {func(*testing.T, kvstore.AtomicKVStore) *memberidentity.Membership { return nil }},
		"retired": {func(t *testing.T, store kvstore.AtomicKVStore) *memberidentity.Membership {
			joinWithToken(t, provider, store, false)
			if err := RetireJoinIdentity(ctx, store, testTrustDomain, ledgerAddrTwo, "gone"); err != nil {
				t.Fatalf("RetireJoinIdentity: %v", err)
			}
			return nil
		}},
		"member removed": {func(t *testing.T, store kvstore.AtomicKVStore) *memberidentity.Membership {
			joinWithToken(t, provider, store, false)
			rec := readLedger(t, store, ledgerAddrTwo)
			return &memberidentity.Membership{RemovedIdentities: map[uint64]string{2: rec.Identity}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			members := tc.prepare(t, store)
			key := joinIdentityPrefix + spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
			before, err := store.Get(ctx, key)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if _, recorded, err := NewMemberLedger(store, testTrustDomain).SetSystemNode(ctx, 2, true, members); err != nil || recorded {
				t.Fatalf("SetSystemNode = recorded %v, err %v; want nothing recorded", recorded, err)
			}
			after, err := store.Get(ctx, key)
			if err != nil || string(after) != string(before) {
				t.Fatalf("record = %q (err %v), want it unchanged: %q", after, err, before)
			}
		})
	}
}

func TestSetSystemNode_StoreFailureIsReported(t *testing.T) {
	provider := newTestClusterCAProvider(t)
	backing := kvstore.NewMemoryKVStore()
	joinWithToken(t, provider, backing, false)
	failure := errors.New("no quorum")

	for name, store := range map[string]*systemNodeStore{
		"read":           {AtomicKVStore: backing, getErr: failure},
		"write":          {AtomicKVStore: backing, casErr: failure},
		"keeps changing": {AtomicKVStore: backing, loseCAS: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, recorded, err := NewMemberLedger(store, testTrustDomain).SetSystemNode(context.Background(), 2, true, nil)
			var storeErr *JoinTokenStoreError
			if recorded || !errors.As(err, &storeErr) {
				t.Fatalf("SetSystemNode = recorded %v, err %v; want *JoinTokenStoreError", recorded, err)
			}
			if !store.loseCAS && !errors.Is(err, failure) {
				t.Fatalf("err = %v, want it to wrap the store's own", err)
			}
		})
	}
	if readLedger(t, backing, ledgerAddrTwo).SystemNode {
		t.Fatal("a failed write recorded the mark")
	}
}

// systemNodeStore fails or loses the calls a ledger write makes.
type systemNodeStore struct {
	kvstore.AtomicKVStore
	getErr, casErr error
	loseCAS        bool
}

func (s *systemNodeStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.AtomicKVStore.Get(ctx, key)
}

func (s *systemNodeStore) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (bool, error) {
	if s.casErr != nil || s.loseCAS {
		return false, s.casErr
	}
	return s.AtomicKVStore.CompareAndSwap(ctx, key, expected, value)
}
