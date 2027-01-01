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

package user

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// lostPrimaryResponseKV answers a PutIfAbsent of a primary record with an
// error: when commit is set the record is stored first, so only the response
// is lost, the unknown outcome kvstore.AtomicKVStore documents.
type lostPrimaryResponseKV struct {
	*memKVStore
	commit bool
}

var errLostResponse = errors.New("response lost")

func (k *lostPrimaryResponseKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if !strings.HasPrefix(key, keyPrefixPrimary) {
		return k.memKVStore.PutIfAbsent(ctx, key, value)
	}
	if k.commit {
		k.putIfAbsent(key, value)
	}
	return false, errLostResponse
}

// TestCreateUser_Sequential_PrimaryLostResponseReconciled: the primary write
// commits and its response is lost (go-qrdb#2628). The create reads the record
// back, finds its own bytes, and finishes: the user is created and fully
// indexed, tenant index included, rather than compensated into a primary
// record no handle or tenant index names.
func TestCreateUser_Sequential_PrimaryLostResponseReconciled(t *testing.T) {
	kv := &lostPrimaryResponseKV{memKVStore: newMemKVStore(), commit: true}
	svc, err := NewStore(kv, &fixedIDGen{id: 77}, WithReconcilePolling(time.Millisecond, 200*time.Millisecond))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	const tenantID = "acme"
	u, err := svc.CreateUser(ctx, &CreateUserRequest{
		Username: "alice",
		Email:    "alice@example.com",
		TenantID: tenantID,
	})
	if err != nil {
		t.Fatalf("CreateUser with a lost primary response: %v", err)
	}
	if u.ID != 77 {
		t.Fatalf("ID = %d, want 77", u.ID)
	}
	assertUserFullyIndexed(t, svc, tenantID, "alice", 77)
	if v, _ := kv.Get(ctx, tenantIndexKey(tenantID, 77)); v == nil {
		t.Error("tenant index key absent after a reconciled create")
	}
	byEmail, err := svc.GetUserByEmail(ctx, tenantID, "alice@example.com")
	if err != nil || byEmail.ID != 77 {
		t.Errorf("GetUserByEmail = %v, %v; want id 77", byEmail, err)
	}
}

// TestCreateUser_Sequential_PrimaryErrorNothingLandedCompensates: the primary
// write errors and nothing lands within the reconcile window. The create fails
// and leaves nothing: no primary record and no handle index keys.
func TestCreateUser_Sequential_PrimaryErrorNothingLandedCompensates(t *testing.T) {
	kv := &lostPrimaryResponseKV{memKVStore: newMemKVStore()}
	svc, err := NewStore(kv, &fixedIDGen{id: 78}, WithReconcilePolling(time.Millisecond, 20*time.Millisecond))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	const tenantID = "acme"
	_, err = svc.CreateUser(ctx, &CreateUserRequest{
		Username: "bob",
		Email:    "bob@example.com",
		TenantID: tenantID,
	})
	if !errors.Is(err, errLostResponse) {
		t.Fatalf("CreateUser: got %v, want the store error", err)
	}
	for _, key := range []string{
		primaryKey(78),
		tenantIndexKey(tenantID, 78),
		usernameIndexKey(tenantID, "bob"),
		emailIndexKey(tenantID, "bob@example.com"),
	} {
		if v, _ := kv.Get(ctx, key); v != nil {
			t.Errorf("key %q present after a failed create", key)
		}
	}
}
