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
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
)

const (
	ledgerTestShard = uint64(1)
	ledgerAddrTwo   = "10.0.0.2:63001"
	ledgerAddrThree = "10.0.0.3:63001"
)

// fakeMemberSource is an advertiser that also reads the committed members'
// identities.
type fakeMemberSource struct {
	fakeFeatureAdvertiser
	members map[uint64]string
	readErr error
}

func (f *fakeMemberSource) SystemMembers(context.Context) (*memberidentity.Membership, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	m := &memberidentity.Membership{Nodes: map[uint64]string{}, Identities: f.members}
	for id := range f.members {
		m.Nodes[id] = fmt.Sprintf("10.0.1.%d:63001", id)
	}
	return m, nil
}

// ledgerCSR returns a parsed CSR for the node at addr and the member identity
// of its key.
func ledgerCSR(t *testing.T, addr string) (*x509.CertificateRequest, string) {
	t.Helper()
	csr := parseTestJoinCSR(t, spiffe.NodeURI(testTrustDomain, addr))
	identity, err := memberIdentityOfKey(csr.PublicKey)
	if err != nil {
		t.Fatalf("memberIdentityOfKey: %v", err)
	}
	return csr, identity
}

// ledgerIdentity makes a well-formed member identity of a key no test node
// holds.
func ledgerIdentity(t *testing.T) string {
	t.Helper()
	_, identity := ledgerCSR(t, "other-key")
	return identity
}

func readLedger(t *testing.T, store kvstore.AtomicKVStore, addr string) admittedRecord {
	t.Helper()
	data, err := store.Get(context.Background(), joinIdentityPrefix+spiffe.NodeURI(testTrustDomain, addr))
	if err != nil {
		t.Fatalf("Get ledger record: %v", err)
	}
	rec, ok := parseAdmitted(data)
	if !ok {
		t.Fatalf("ledger record of %s = %q, want an admitted one", addr, data)
	}
	return rec
}

func resolveLedger(store kvstore.AtomicKVStore, replicaID uint64, addr, override string) (string, error) {
	return NewMemberLedger(store, testTrustDomain).AdmittedIdentity(context.Background(), ledgerTestShard, replicaID, addr, override, nil)
}

func recordAdded(ctx context.Context, store kvstore.AtomicKVStore, replicaID uint64, addr, identity string) error {
	return NewMemberLedger(store, testTrustDomain).RecordAdded(ctx, replicaID, addr, identity, nil)
}

func TestJoinReply_NamesTheCommittedMembers(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)
	members := map[uint64]string{1: ledgerIdentity(t), 3: ledgerIdentity(t)}

	t.Run("token", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		token, _, err := MintJoinToken(ctx, store, testTrustDomain, ledgerAddrTwo, 0, false)
		if err != nil {
			t.Fatalf("MintJoinToken: %v", err)
		}
		nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
		_, csrDER := buildMatchingJoinCSR(t, nodeURI)
		resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, &JoinRequest{
			Token: token, CSRDER: csrDER, NodeURI: nodeURI, ReplicaID: 2, ReleaseVersion: joinerRelease(),
		}, &fakeMemberSource{members: members})
		if resp.Error != "" || !maps.Equal(resp.MemberIdentities, members) {
			t.Fatalf("reply = error %q, members %v; want members %v", resp.Error, resp.MemberIdentities, members)
		}
	})

	t.Run("approval, delivered and polled again", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
		csr, _ := ledgerCSR(t, ledgerAddrTwo)
		req := &JoinRequest{CSRDER: csr.Raw, NodeURI: nodeURI, ReplicaID: 2, ReleaseVersion: joinerRelease()}
		src := &fakeMemberSource{members: members}

		queued := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, src)
		if !queued.Pending || len(queued.MemberIdentities) != 0 {
			t.Fatalf("reply to an undecided request = %+v, want pending with no members", queued)
		}
		if _, err := ApproveJoinRequest(ctx, store, testTrustDomain, queued.RequestID, ledgerAddrTwo, "operator-1", false); err != nil {
			t.Fatalf("ApproveJoinRequest: %v", err)
		}
		for _, poll := range []string{"delivery", "cached delivery"} {
			resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, src)
			if resp.Error != "" || len(resp.CertPEM) == 0 || !maps.Equal(resp.MemberIdentities, members) {
				t.Fatalf("%s = error %q, members %v; want a leaf and members %v", poll, resp.Error, resp.MemberIdentities, members)
			}
		}
		src.readErr = errors.New("no leader")
		if resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, req, src); resp.Error == "" || len(resp.CertPEM) != 0 {
			t.Fatalf("cached delivery with unreadable members = %+v, want a refusal the joiner retries", resp)
		}
	})

	t.Run("unreadable members withhold the leaf and admit nobody", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		csr, _ := ledgerCSR(t, ledgerAddrTwo)
		nodeURI := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
		resp := issueAndAdmit(ctx, provider, store, nodeURI, csr, 2, nil, "", false, &fakeMemberSource{readErr: errors.New("no leader")})
		if resp.Error == "" || len(resp.CertPEM) != 0 {
			t.Fatalf("reply = %+v, want a refusal", resp)
		}
		if data, err := store.Get(ctx, joinIdentityPrefix+nodeURI); err != nil || data != nil {
			t.Fatalf("ledger record = %q (err %v), want none", data, err)
		}
	})
}

func TestJoinLedger_RecordsTheSignedKey(t *testing.T) {
	provider := newTestClusterCAProvider(t)
	store := kvstore.NewMemoryKVStore()
	csr, want := ledgerCSR(t, ledgerAddrTwo)

	resp := issueAndAdmit(context.Background(), provider, store, spiffe.NodeURI(testTrustDomain, ledgerAddrTwo), csr, 2, nil, "", false, nil)
	if resp.Error != "" {
		t.Fatalf("issueAndAdmit: %s", resp.Error)
	}
	signed, err := cluster.MemberIdentityFromPEM(resp.CertPEM)
	if err != nil {
		t.Fatalf("MemberIdentityFromPEM: %v", err)
	}
	rec := readLedger(t, store, ledgerAddrTwo)
	if rec.Identity != signed || rec.Identity != want || rec.ReplicaID != 2 {
		t.Fatalf("ledger = replica %d identity %q, want replica 2 identity %q", rec.ReplicaID, rec.Identity, signed)
	}
	if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != signed {
		t.Fatalf("AdmittedIdentity = %q, %v; want the signed key %q", got, err, signed)
	}
	if got, err := resolveLedger(store, 2, ledgerAddrTwo, signed); err != nil || got != signed {
		t.Fatalf("AdmittedIdentity with the same identity given = %q, %v; want %q", got, err, signed)
	}
}

func TestJoinLedger_ContradictingRecordRefused(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)
	join := func(t *testing.T, store kvstore.AtomicKVStore, addr string, csr *x509.CertificateRequest, replicaID uint64, adv FeatureAdvertiser) *JoinResponse {
		t.Helper()
		return issueAndAdmit(ctx, provider, store, spiffe.NodeURI(testTrustDomain, addr), csr, replicaID, nil, "", false, adv)
	}
	// admitted returns a ledger holding replica 2 at ledgerAddrTwo.
	admitted := func(t *testing.T) (kvstore.AtomicKVStore, *x509.CertificateRequest, string) {
		t.Helper()
		store := kvstore.NewMemoryKVStore()
		csr, identity := ledgerCSR(t, ledgerAddrTwo)
		if resp := join(t, store, ledgerAddrTwo, csr, 2, nil); resp.Error != "" {
			t.Fatalf("first join: %s", resp.Error)
		}
		return store, csr, identity
	}
	wantMismatch := func(t *testing.T, err error) {
		t.Helper()
		var mismatch *cluster.MemberAddressMismatchError
		if !errors.As(err, &mismatch) || mismatch.Committed != ledgerAddrTwo || mismatch.Address != ledgerAddrThree {
			t.Fatalf("error = %v, want *cluster.MemberAddressMismatchError from %s to %s", err, ledgerAddrTwo, ledgerAddrThree)
		}
	}

	t.Run("a joiner with a recorded number", func(t *testing.T) {
		store, _, _ := admitted(t)
		csr, identity := ledgerCSR(t, ledgerAddrThree)
		adv := &fakeFeatureAdvertiser{}
		if resp := join(t, store, ledgerAddrThree, csr, 2, adv); resp.Error != joinContradictionReason || len(resp.CertPEM) != 0 {
			t.Fatalf("reply = %+v, want %q and no leaf", resp, joinContradictionReason)
		}
		if n := adv.callCount(); n != 0 {
			t.Fatalf("a refused joiner was advertised %d times", n)
		}
		// The refusal left nothing behind: the node joins under its own number.
		if resp := join(t, store, ledgerAddrThree, csr, 3, nil); resp.Error != "" {
			t.Fatalf("join under a free number after the refusal: %s", resp.Error)
		}
		if rec := readLedger(t, store, ledgerAddrThree); rec.ReplicaID != 3 || rec.Identity != identity {
			t.Fatalf("ledger = %+v, want replica 3 with %s", rec, identity)
		}
		if rec := readLedger(t, store, ledgerAddrTwo); rec.ReplicaID != 2 {
			t.Fatalf("the first record changed: %+v", rec)
		}
	})

	t.Run("a joiner with a recorded key", func(t *testing.T) {
		store, csr, identity := admitted(t)
		if resp := join(t, store, ledgerAddrThree, csr, 3, nil); resp.Error != joinContradictionReason {
			t.Fatalf("reply = %+v, want %q", resp, joinContradictionReason)
		}
		wantMismatch(t, claimLedgerMember(ctx, store, spiffe.NodeURI(testTrustDomain, ledgerAddrThree), 3, identity))
	})

	t.Run("a joiner with the number of a committed member", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		csr, _ := ledgerCSR(t, ledgerAddrTwo)
		src := &fakeMemberSource{members: map[uint64]string{1: ledgerIdentity(t)}}
		if resp := join(t, store, ledgerAddrTwo, csr, 1, src); resp.Error != joinContradictionReason {
			t.Fatalf("reply = %+v, want %q", resp, joinContradictionReason)
		}
		if n := src.callCount(); n != 0 {
			t.Fatalf("a refused joiner was advertised %d times", n)
		}
	})

	t.Run("an add that names a recorded number at another address", func(t *testing.T) {
		store, _, _ := admitted(t)
		_, err := resolveLedger(store, 2, ledgerAddrThree, "")
		wantMismatch(t, err)
		_, err = resolveLedger(store, 2, ledgerAddrThree, ledgerIdentity(t))
		wantMismatch(t, err)
		wantMismatch(t, recordAdded(ctx, store, 2, ledgerAddrThree, ledgerIdentity(t)))
		if data, err := store.Get(ctx, joinIdentityPrefix+spiffe.NodeURI(testTrustDomain, ledgerAddrThree)); err != nil || data != nil {
			t.Fatalf("a refused record was kept: %q (err %v)", data, err)
		}
	})

	t.Run("an add that names a recorded key at another address", func(t *testing.T) {
		store, _, identity := admitted(t)
		_, err := resolveLedger(store, 3, ledgerAddrThree, identity)
		wantMismatch(t, err)
	})

	t.Run("an add that gives another key for a recorded address", func(t *testing.T) {
		store, _, identity := admitted(t)
		other := ledgerIdentity(t)
		_, resolveErr := resolveLedger(store, 2, ledgerAddrTwo, other)
		for _, err := range []error{resolveErr, recordAdded(ctx, store, 2, ledgerAddrTwo, other)} {
			var conflict *cluster.MemberIdentityConflictError
			if !errors.As(err, &conflict) || conflict.Committed != identity || conflict.Override != other {
				t.Fatalf("error = %v, want *cluster.MemberIdentityConflictError naming both keys", err)
			}
		}
		if rec := readLedger(t, store, ledgerAddrTwo); rec.Identity != identity {
			t.Fatalf("the first record changed to %s", rec.Identity)
		}
	})
}

func TestJoinLedger_NeverTakesTheJoinersClaim(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)

	t.Run("address", func(t *testing.T) {
		// The token is bound to node 2; the joiner says it is node 3.
		store := kvstore.NewMemoryKVStore()
		token, _, err := MintJoinToken(ctx, store, testTrustDomain, ledgerAddrTwo, 0, false)
		if err != nil {
			t.Fatalf("MintJoinToken: %v", err)
		}
		claimed := spiffe.NodeURI(testTrustDomain, ledgerAddrThree)
		csr, identity := ledgerCSR(t, ledgerAddrThree)
		resp := HandleJoinRequest(ctx, provider, store, testTrustDomain, &JoinRequest{
			Token: token, CSRDER: csr.Raw, NodeURI: claimed, ReplicaID: 2, ReleaseVersion: joinerRelease(),
		}, nil)
		if resp.Error != "" {
			t.Fatalf("HandleJoinRequest: %s", resp.Error)
		}
		if rec := readLedger(t, store, ledgerAddrTwo); rec.Identity != identity {
			t.Fatalf("record of the token's node = %+v, want the signed key %s", rec, identity)
		}
		if got, err := resolveLedger(store, 3, ledgerAddrThree, ""); err != nil || got != "" {
			t.Fatalf("the address the joiner claimed resolves to %q (err %v), want nothing", got, err)
		}
	})

	t.Run("a node's own boot record names no key", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := MarkJoinIdentityAdmitted(ctx, store, spiffe.NodeURI(testTrustDomain, ledgerAddrTwo), time.Now().Add(time.Hour), "7"); err != nil {
			t.Fatalf("MarkJoinIdentityAdmitted: %v", err)
		}
		if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != "" {
			t.Fatalf("a self-recorded node resolves to %q (err %v), want nothing", got, err)
		}
	})
}

func TestMemberLedger_RecordAdded(t *testing.T) {
	ctx := context.Background()
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	identity, other := ledgerIdentity(t), ledgerIdentity(t)
	soon := time.Now().Add(time.Hour).UTC().Truncate(time.Second)

	t.Run("records a node the ledger does not know", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != identity {
			t.Fatalf("AdmittedIdentity = %q, %v; want %q", got, err, identity)
		}
		// The node's own boot supplies the expiry of its certificate, and
		// nothing else.
		if err := MarkJoinIdentityAdmitted(ctx, store, uri, soon, "9"); err != nil {
			t.Fatalf("MarkJoinIdentityAdmitted: %v", err)
		}
		rec := readLedger(t, store, ledgerAddrTwo)
		if !rec.NotAfter.Equal(soon) || rec.Serial != "9" || rec.Identity != identity || rec.ReplicaID != 2 {
			t.Fatalf("record after the node's boot = %+v", rec)
		}
	})

	t.Run("completes the node's own boot record", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := MarkJoinIdentityAdmitted(ctx, store, uri, soon, "9"); err != nil {
			t.Fatalf("MarkJoinIdentityAdmitted: %v", err)
		}
		if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		rec := readLedger(t, store, ledgerAddrTwo)
		if rec.Identity != identity || rec.ReplicaID != 2 || !rec.NotAfter.Equal(soon) || rec.Serial != "9" {
			t.Fatalf("record = %+v", rec)
		}
	})

	t.Run("replaces the key of a lapsed admission", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		lapsed := encodeAdmittedRecord(admittedRecord{NotAfter: time.Now().Add(-time.Hour), ReplicaID: 2, Identity: other})
		if err := store.Put(ctx, joinIdentityPrefix+uri, lapsed); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != other {
			t.Fatalf("a lapsed admission resolves to %q (err %v), want its key", got, err)
		}
		if got, err := resolveLedger(store, 2, ledgerAddrTwo, identity); err != nil || got != "" {
			t.Fatalf("a new key for a lapsed admission = %q, %v; want no contradiction", got, err)
		}
		if err := recordAdded(ctx, store, 4, ledgerAddrTwo, identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		if rec := readLedger(t, store, ledgerAddrTwo); rec.Identity != identity || rec.ReplicaID != 4 {
			t.Fatalf("record = %+v, want replica 4 with the new key", rec)
		}
	})

	t.Run("leaves a retired node and a join in flight alone", func(t *testing.T) {
		for name, value := range map[string][]byte{"retired": encodeRetired("gone"), "pending": pendingValue(time.Now().Add(time.Hour))} {
			store := kvstore.NewMemoryKVStore()
			if err := store.Put(ctx, joinIdentityPrefix+uri, value); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
				t.Fatalf("%s: RecordAdded: %v", name, err)
			}
			if got, err := store.Get(ctx, joinIdentityPrefix+uri); err != nil || string(got) != string(value) {
				t.Fatalf("%s: record = %q (err %v), want it unchanged", name, got, err)
			}
			if got, err := resolveLedger(store, 2, ledgerAddrTwo, ""); err != nil || got != "" {
				t.Fatalf("%s: resolves to %q (err %v), want nothing", name, got, err)
			}
		}
	})

	t.Run("an address that is no node name is not recorded", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := recordAdded(ctx, store, 2, "", identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		if got, err := resolveLedger(store, 2, "", identity); err != nil || got != "" {
			t.Fatalf("AdmittedIdentity of no address = %q, %v", got, err)
		}
	})
}

// A number is free again once the admission that claimed it is gone, and a
// retired node keeps its key but not its number.
func TestJoinLedger_ReleasedClaims(t *testing.T) {
	ctx := context.Background()
	two, three := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo), spiffe.NodeURI(testTrustDomain, ledgerAddrThree)

	t.Run("admission rolled back", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if err := claimLedgerMember(ctx, store, two, 2, ledgerIdentity(t)); err != nil {
			t.Fatalf("claimLedgerMember: %v", err)
		}
		if err := claimLedgerMember(ctx, store, three, 2, ledgerIdentity(t)); err != nil {
			t.Fatalf("a claim whose admission is gone still stands: %v", err)
		}
	})

	t.Run("join in flight", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		if ok, _, err := ReserveJoinIdentity(ctx, store, two, 0); err != nil || !ok {
			t.Fatalf("ReserveJoinIdentity = %v, %v", ok, err)
		}
		if err := claimLedgerMember(ctx, store, two, 2, ledgerIdentity(t)); err != nil {
			t.Fatalf("claimLedgerMember: %v", err)
		}
		var mismatch *cluster.MemberAddressMismatchError
		if err := claimLedgerMember(ctx, store, three, 2, ledgerIdentity(t)); !errors.As(err, &mismatch) {
			t.Fatalf("claim of a number a live join holds = %v, want *cluster.MemberAddressMismatchError", err)
		}
	})

	t.Run("retired", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		identity := ledgerIdentity(t)
		if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		if err := RetireJoinIdentity(ctx, store, testTrustDomain, ledgerAddrTwo, "gone"); err != nil {
			t.Fatalf("RetireJoinIdentity: %v", err)
		}
		if err := claimLedgerMember(ctx, store, three, 2, ledgerIdentity(t)); err != nil {
			t.Fatalf("the number of a retired node: %v", err)
		}
		var mismatch *cluster.MemberAddressMismatchError
		if err := claimLedgerMember(ctx, store, three, 3, identity); !errors.As(err, &mismatch) {
			t.Fatalf("the key of a retired node at another address = %v, want *cluster.MemberAddressMismatchError", err)
		}
	})
}

// A node the group removed can come back only with a new key, so its old record
// neither names a key nor stands in the way of the new one.
func TestJoinLedger_RemovedMemberIsSpent(t *testing.T) {
	ctx := context.Background()
	old, renewed := ledgerIdentity(t), ledgerIdentity(t)
	store := kvstore.NewMemoryKVStore()
	if err := recordAdded(ctx, store, 2, ledgerAddrTwo, old); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	ledger := NewMemberLedger(store, testTrustDomain)
	removed := &memberidentity.Membership{
		Removed:           map[uint64]struct{}{2: {}},
		RemovedIdentities: map[uint64]string{2: old},
	}
	if got, err := ledger.AdmittedIdentity(ctx, ledgerTestShard, 4, ledgerAddrTwo, "", removed); err != nil || got != "" {
		t.Fatalf("AdmittedIdentity of a removed member = %q, %v; want nothing", got, err)
	}
	if _, err := ledger.AdmittedIdentity(ctx, ledgerTestShard, 4, ledgerAddrTwo, renewed, removed); err != nil {
		t.Fatalf("a new key at the address of a removed member: %v", err)
	}
	if err := ledger.RecordAdded(ctx, 4, ledgerAddrTwo, renewed, removed); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	if rec := readLedger(t, store, ledgerAddrTwo); rec.Identity != renewed || rec.ReplicaID != 4 {
		t.Fatalf("record = %+v, want replica 4 with the new key", rec)
	}
}

// member add before the token leaves the mint as it was, and holds the joiner
// to the key the administrator gave.
func TestJoinLedger_TokenAfterMemberAdd(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	csr, identity := ledgerCSR(t, ledgerAddrTwo)
	if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
		t.Fatalf("RecordAdded: %v", err)
	}
	if _, _, err := MintJoinToken(ctx, store, testTrustDomain, ledgerAddrTwo, 0, false); err != nil {
		t.Fatalf("MintJoinToken after member add: %v", err)
	}
	resp := issueAndAdmit(ctx, newTestClusterCAProvider(t), store, spiffe.NodeURI(testTrustDomain, ledgerAddrTwo), csr, 2, nil, "", false, nil)
	if resp.Error != "" {
		t.Fatalf("join with the added key: %s", resp.Error)
	}
	if rec := readLedger(t, store, ledgerAddrTwo); rec.Identity != identity || rec.NotAfter.IsZero() {
		t.Fatalf("record = %+v, want the added key and the leaf's expiry", rec)
	}
}

func TestJoinLedger_StoreFailures(t *testing.T) {
	ctx := context.Background()
	identity := ledgerIdentity(t)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	recorded := func(t *testing.T) kvstore.AtomicKVStore {
		t.Helper()
		store := kvstore.NewMemoryKVStore()
		if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); err != nil {
			t.Fatalf("RecordAdded: %v", err)
		}
		return store
	}
	selfRecorded := kvstore.NewMemoryKVStore()
	if err := MarkJoinIdentityAdmitted(ctx, selfRecorded, uri, time.Time{}, ""); err != nil {
		t.Fatalf("MarkJoinIdentityAdmitted: %v", err)
	}
	for name, call := range map[string]func() error{
		"resolve reads the record": func() error {
			_, err := resolveLedger(&faultyJoinStore{AtomicKVStore: recorded(t), failGetOnPrefix: joinIdentityPrefix}, 2, ledgerAddrTwo, "")
			return err
		},
		"resolve reads a claim": func() error {
			_, err := resolveLedger(&faultyJoinStore{AtomicKVStore: recorded(t), failGetOnPrefix: joinLedgerPrefix}, 2, ledgerAddrTwo, "")
			return err
		},
		"record reads the record": func() error {
			return recordAdded(ctx, &faultyJoinStore{AtomicKVStore: recorded(t), failGetOnPrefix: joinIdentityPrefix}, 2, ledgerAddrTwo, identity)
		},
		"record writes the record": func() error {
			return recordAdded(ctx, &faultyJoinStore{AtomicKVStore: kvstore.NewMemoryKVStore(), failPutIfAbsentOnPrefix: joinIdentityPrefix}, 2, ledgerAddrTwo, identity)
		},
		"record completes the record": func() error {
			return recordAdded(ctx, &faultyJoinStore{AtomicKVStore: selfRecorded, failCompareAndSwapOnPrefix: joinIdentityPrefix}, 2, ledgerAddrTwo, identity)
		},
		"claim writes": func() error {
			return claimLedgerMember(ctx, &faultyJoinStore{AtomicKVStore: kvstore.NewMemoryKVStore(), failPutIfAbsentOnPrefix: joinLedgerPrefix}, uri, 2, identity)
		},
		"claim reads the holder's claim": func() error {
			return claimLedgerMember(ctx, &faultyJoinStore{AtomicKVStore: recorded(t), failGetOnPrefix: joinLedgerPrefix}, uri, 2, identity)
		},
	} {
		var storeErr *JoinTokenStoreError
		if err := call(); !errors.As(err, &storeErr) {
			t.Errorf("%s: error = %v, want *JoinTokenStoreError", name, err)
		}
	}
}

// countdownStore fails the failAt-th operation the join ledger makes, or none
// when failAt is past the last one.
type countdownStore struct {
	kvstore.AtomicKVStore
	failAt, calls int
}

func (s *countdownStore) fail() bool {
	s.calls++
	return s.calls == s.failAt
}

func (s *countdownStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.fail() {
		return nil, errInjectedFault
	}
	return s.AtomicKVStore.Get(ctx, key)
}

func (s *countdownStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.fail() {
		return false, errInjectedFault
	}
	return s.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (s *countdownStore) CompareAndSwap(ctx context.Context, key string, current, next []byte) (bool, error) {
	if s.fail() {
		return false, errInjectedFault
	}
	return s.AtomicKVStore.CompareAndSwap(ctx, key, current, next)
}

// TestJoinLedger_AnyStoreFailureFailsClosed fails every store operation of a
// join, an add and a lookup in turn: none hands out a certificate or an
// identity, and none reports a record it did not write.
func TestJoinLedger_AnyStoreFailureFailsClosed(t *testing.T) {
	ctx := context.Background()
	provider := newTestClusterCAProvider(t)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	csr, identity := ledgerCSR(t, ledgerAddrTwo)

	// A lapsed admission of the same key: its claims exist and are renewed.
	lapsed := func(t *testing.T) kvstore.AtomicKVStore {
		t.Helper()
		store := kvstore.NewMemoryKVStore()
		if err := claimLedgerMember(ctx, store, uri, 2, identity); err != nil {
			t.Fatalf("claimLedgerMember: %v", err)
		}
		if err := store.Put(ctx, joinIdentityPrefix+uri, encodeAdmittedRecord(admittedRecord{
			AdmittedAt: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(-time.Hour), ReplicaID: 2, Identity: identity,
		})); err != nil {
			t.Fatalf("Put: %v", err)
		}
		return store
	}
	empty := func(*testing.T) kvstore.AtomicKVStore { return kvstore.NewMemoryKVStore() }

	for _, tc := range []struct {
		name  string
		store func(*testing.T) kvstore.AtomicKVStore
		// call reports whether the operation handed its result out.
		call func(store kvstore.AtomicKVStore) bool
	}{
		{"first join", empty, func(store kvstore.AtomicKVStore) bool {
			return len(issueAndAdmit(ctx, provider, store, uri, csr, 2, nil, "", false, nil).CertPEM) != 0
		}},
		{"join after a lapse", lapsed, func(store kvstore.AtomicKVStore) bool {
			return len(issueAndAdmit(ctx, provider, store, uri, csr, 2, nil, "", false, nil).CertPEM) != 0
		}},
		{"member add", empty, func(store kvstore.AtomicKVStore) bool {
			return recordAdded(ctx, store, 2, ledgerAddrTwo, identity) == nil
		}},
		{"lookup", lapsed, func(store kvstore.AtomicKVStore) bool {
			got, err := resolveLedger(store, 2, ledgerAddrTwo, "")
			return err == nil && got == identity
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			whole := &countdownStore{AtomicKVStore: tc.store(t)}
			if !tc.call(whole) || whole.calls == 0 {
				t.Fatalf("without a failure: refused after %d operations", whole.calls)
			}
			for n := 1; n <= whole.calls; n++ {
				if tc.call(&countdownStore{AtomicKVStore: tc.store(t), failAt: n}) {
					t.Errorf("succeeded although store operation %d of %d failed", n, whole.calls)
				}
			}
		})
	}
}

// racingStore lets another member win every compare-and-swap, or every create,
// on keys under prefix.
type racingStore struct {
	kvstore.AtomicKVStore
	prefix string
}

func (s *racingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if strings.HasPrefix(key, s.prefix) {
		return false, nil
	}
	return s.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (s *racingStore) CompareAndSwap(ctx context.Context, key string, current, next []byte) (bool, error) {
	if strings.HasPrefix(key, s.prefix) {
		return false, nil
	}
	return s.AtomicKVStore.CompareAndSwap(ctx, key, current, next)
}

func TestJoinLedger_ContendedKeyIsReported(t *testing.T) {
	ctx := context.Background()
	identity := ledgerIdentity(t)
	uri := spiffe.NodeURI(testTrustDomain, ledgerAddrTwo)
	held := kvstore.NewMemoryKVStore()
	if err := claimLedgerMember(ctx, held, uri, 2, identity); err != nil {
		t.Fatalf("claimLedgerMember: %v", err)
	}
	for name, err := range map[string]error{
		"claim that vanishes": claimLedgerMember(ctx, &racingStore{AtomicKVStore: kvstore.NewMemoryKVStore(), prefix: joinLedgerPrefix}, uri, 2, identity),
		"claim that changes":  claimLedgerMember(ctx, &racingStore{AtomicKVStore: held, prefix: joinLedgerPrefix}, uri, 2, identity),
		"record":              recordAdded(ctx, &racingStore{AtomicKVStore: kvstore.NewMemoryKVStore(), prefix: joinIdentityPrefix}, 2, ledgerAddrTwo, identity),
	} {
		if !errors.Is(err, errLedgerContended) {
			t.Errorf("%s: error = %v, want errLedgerContended", name, err)
		}
	}
}

// TestJoinLedger_UnreadableEntriesFailClosed plants entries no build wrote: a
// claim that names nobody is an error, and a record that cannot be read keeps
// what it claimed.
func TestJoinLedger_UnreadableEntriesFailClosed(t *testing.T) {
	ctx := context.Background()
	identity := ledgerIdentity(t)
	number := replicaClaim(2).key

	store := kvstore.NewMemoryKVStore()
	if err := store.Put(ctx, number, []byte("{")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var storeErr *JoinTokenStoreError
	if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); !errors.As(err, &storeErr) {
		t.Errorf("recording over an unreadable claim: error = %v, want *JoinTokenStoreError", err)
	}
	if _, err := resolveLedger(store, 2, ledgerAddrTwo, identity); !errors.As(err, &storeErr) {
		t.Errorf("resolving against an unreadable claim: error = %v, want *JoinTokenStoreError", err)
	}

	for _, holder := range []string{spiffe.NodeURI(testTrustDomain, ledgerAddrThree), "no node name"} {
		if err := store.Put(ctx, number, encodeLedgerClaim(holder)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if err := store.Put(ctx, joinIdentityPrefix+holder, []byte("unknown")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		var mismatch *cluster.MemberAddressMismatchError
		if err := recordAdded(ctx, store, 2, ledgerAddrTwo, identity); !errors.As(err, &mismatch) {
			t.Errorf("number held by the unreadable record of %q: error = %v, want *cluster.MemberAddressMismatchError", holder, err)
		} else if mismatch.Committed != nodeAddress(holder) || mismatch.Address != ledgerAddrTwo {
			t.Errorf("refusal names %q and %q", mismatch.Committed, mismatch.Address)
		}
	}
	// The unreadable record itself is not overwritten either.
	if err := recordAdded(ctx, store, 3, ledgerAddrThree, identity); err != nil {
		t.Errorf("recording the node of an unreadable record: %v", err)
	}
	data, err := store.Get(ctx, joinIdentityPrefix+spiffe.NodeURI(testTrustDomain, ledgerAddrThree))
	if err != nil || string(data) != "unknown" {
		t.Errorf("unreadable record = %q (err %v), want it left as it was", data, err)
	}
}

// TestJoinedMemberIdentities_FileFailures covers a data directory that cannot
// be read or written.
func TestJoinedMemberIdentities_FileFailures(t *testing.T) {
	members := map[uint64]string{1: ledgerIdentity(t)}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	occupied := t.TempDir()
	if err := os.MkdirAll(filepath.Join(occupied, joinMembersFile, "x"), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	for name, dir := range map[string]string{"the data directory is a file": file, "the file's name is a directory": occupied} {
		var writeErr *clustertls.WriteError
		if err := recordJoinMembers(dir, members); !errors.As(err, &writeErr) {
			t.Errorf("%s: recordJoinMembers = %v, want *clustertls.WriteError", name, err)
		}
		identities := map[uint64]string{}
		if err := AddJoinedMemberIdentities(dir, identities); err == nil || len(identities) != 0 {
			t.Errorf("%s: AddJoinedMemberIdentities = %v, identities %v; want an error and none", name, err, identities)
		}
	}
}

func TestJoinedMemberIdentities_FileRoundTrip(t *testing.T) {
	one, three, self := ledgerIdentity(t), ledgerIdentity(t), ledgerIdentity(t)

	t.Run("adds what the configuration does not name", func(t *testing.T) {
		dir := t.TempDir()
		if err := recordJoinMembers(dir, map[uint64]string{1: one, 2: one, 3: three}); err != nil {
			t.Fatalf("recordJoinMembers: %v", err)
		}
		identities := map[uint64]string{2: self}
		if err := AddJoinedMemberIdentities(dir, identities); err != nil {
			t.Fatalf("AddJoinedMemberIdentities: %v", err)
		}
		if want := map[uint64]string{1: one, 2: self, 3: three}; !maps.Equal(identities, want) {
			t.Fatalf("identities = %v, want %v", identities, want)
		}
	})

	t.Run("a key the configuration gives another number is not named twice", func(t *testing.T) {
		dir := t.TempDir()
		if err := recordJoinMembers(dir, map[uint64]string{1: one}); err != nil {
			t.Fatalf("recordJoinMembers: %v", err)
		}
		identities := map[uint64]string{4: one}
		if err := AddJoinedMemberIdentities(dir, identities); err != nil {
			t.Fatalf("AddJoinedMemberIdentities: %v", err)
		}
		if !maps.Equal(identities, map[uint64]string{4: one}) {
			t.Fatalf("identities = %v, want the configured entry alone", identities)
		}
	})

	t.Run("a node that never joined has none", func(t *testing.T) {
		dir := t.TempDir()
		if err := recordJoinMembers(dir, nil); err != nil {
			t.Fatalf("recordJoinMembers: %v", err)
		}
		identities := map[uint64]string{}
		if err := AddJoinedMemberIdentities(dir, identities); err != nil || len(identities) != 0 {
			t.Fatalf("identities = %v, err %v; want none", identities, err)
		}
	})

	t.Run("a malformed identity is refused", func(t *testing.T) {
		var format *cluster.MemberIdentityFormatError
		for _, members := range []map[uint64]string{{1: "not-an-identity"}, {0: one}} {
			dir := t.TempDir()
			if err := recordJoinMembers(dir, members); err == nil {
				t.Errorf("recordJoinMembers(%v) succeeded", members)
			}
			if err := AddJoinedMemberIdentities(dir, map[uint64]string{}); err != nil {
				t.Errorf("a refused list was written: %v", err)
			}
		}
		if err := recordJoinMembers(t.TempDir(), map[uint64]string{1: "not-an-identity"}); !errors.As(err, &format) {
			t.Fatalf("error = %v, want *cluster.MemberIdentityFormatError", err)
		}
	})
}
