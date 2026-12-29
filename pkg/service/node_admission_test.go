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

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// A node admitted by a layer above is added without an identity.
func TestRecordNodeAdmission(t *testing.T) {
	ctx := context.Background()
	svc, host := ledgerAdmin(kvstore.NewMemoryKVStore())
	if err := RecordNodeAdmission(ctx, svc, 4, "four.example:1", identityNewNode, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("RecordNodeAdmission: %v", err)
	}
	if err := svc.AddMember(ctx, shard.ShardKV, 4, "four.example:1", ""); err != nil {
		t.Fatalf("AddMember of the admitted node: %v", err)
	}
	if len(host.addedIdentities) != 1 || host.addedIdentities[0] != identityNewNode {
		t.Fatalf("proposed %v, want the admitted identity", host.addedIdentities)
	}
}

func TestRecordNodeAdmission_Refused(t *testing.T) {
	noLeader := errors.New("no leader")
	bound, _ := ledgerAdmin(kvstore.NewMemoryKVStore())
	leaderless, host := ledgerAdmin(kvstore.NewMemoryKVStore())
	host.membershipErr = noLeader

	for name, tc := range map[string]struct {
		admin    AdminServicer
		replica  uint64
		identity string
		refusal  MemberIdentityRefusal
		cause    error
	}{
		"no admin service":           {nil, 4, identityNewNode, IdentityUnknown, errNoMemberLedger},
		"no ledger":                  {NewAdminService(clusteredMockHost()), 4, identityNewNode, IdentityUnknown, errNoMemberLedger},
		"membership unreadable":      {leaderless, 4, identityNewNode, IdentityMembershipUnavailable, noLeader},
		"the number of a member":     {bound, 2, identityNewNode, IdentityConflict, nil},
		"the key of a member":        {bound, 4, identityTwo, IdentityConflict, nil},
		"an identity that is no key": {bound, 4, "four", IdentityInvalid, nil},
	} {
		t.Run(name, func(t *testing.T) {
			err := RecordNodeAdmission(context.Background(), tc.admin, tc.replica, "four.example:1", tc.identity, time.Now().Add(time.Hour))
			var mie *MemberIdentityError
			if !errors.As(err, &mie) || mie.Refusal() != tc.refusal || mie.ReplicaID != tc.replica || mie.ShardID != shard.ShardKV {
				t.Fatalf("RecordNodeAdmission = %v, want *MemberIdentityError with refusal %d", err, tc.refusal)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Fatalf("RecordNodeAdmission = %v, want it to wrap %v", err, tc.cause)
			}
		})
	}
}
