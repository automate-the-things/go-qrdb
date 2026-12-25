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

package dekconv

import (
	"context"
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestStatusConvertsKeyNameAndLifecycleTimes covers the named-key fields of
// a status response: key_name passes through, and a non-zero
// disabled_at_unix or destroyed_at_unix becomes a UTC time while zero leaves
// the field nil.
func TestStatusConvertsKeyNameAndLifecycleTimes(t *testing.T) {
	cases := []struct {
		name          string
		resp          *pb.TenantDEKStatusResponse
		wantKeyName   string
		wantDisabled  int64
		wantDestroyed int64
	}{
		{
			name:        "default keyring has no name and no lifecycle times",
			resp:        &pb.TenantDEKStatusResponse{TenantId: "acme"},
			wantKeyName: "",
		},
		{
			name:        "live named key",
			resp:        &pb.TenantDEKStatusResponse{TenantId: "acme", KeyName: "billing"},
			wantKeyName: "billing",
		},
		{
			name:         "disabled named key",
			resp:         &pb.TenantDEKStatusResponse{TenantId: "acme", KeyName: "billing", DisabledAtUnix: 300},
			wantKeyName:  "billing",
			wantDisabled: 300,
		},
		{
			name: "destroyed named key",
			resp: &pb.TenantDEKStatusResponse{
				TenantId: "acme", KeyName: "billing", DisabledAtUnix: 300, DestroyedAtUnix: 400,
			},
			wantKeyName:   "billing",
			wantDisabled:  300,
			wantDestroyed: 400,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Status(tc.resp)
			if got.KeyName != tc.wantKeyName {
				t.Fatalf("KeyName = %q, want %q", got.KeyName, tc.wantKeyName)
			}
			checkTime(t, "DisabledAt", got.DisabledAt, tc.wantDisabled)
			checkTime(t, "DestroyedAt", got.DestroyedAt, tc.wantDestroyed)
		})
	}
}

// TestListKeysConvertsEveryField: each field of a named key survives the
// conversion, zero times stay nil, and an empty list is not nil.
func TestListKeysConvertsEveryField(t *testing.T) {
	got := ListKeys(&pb.TenantDEKListKeysResponse{Keys: []*pb.TenantDEKKey{
		{
			TenantId: "acme", Name: "billing", Algorithm: "AES-256-GCM", CurrentVersion: 3,
			CreatedAtUnix: 100, ProviderId: "software", KeyRef: "acme-kek",
		},
		{TenantId: "acme", Name: "payments", CreatedAtUnix: 200, DisabledAtUnix: 300, DestroyedAtUnix: 400},
	}})
	if len(got.Keys) != 2 {
		t.Fatalf("Keys = %+v, want 2", got.Keys)
	}
	live, gone := got.Keys[0], got.Keys[1]
	if live.TenantID != "acme" || live.Name != "billing" || live.Algorithm != "AES-256-GCM" ||
		live.CurrentVersion != 3 || live.ProviderID != "software" || live.KeyRef != "acme-kek" {
		t.Fatalf("live key = %+v", live)
	}
	checkTime(t, "live CreatedAt", &live.CreatedAt, 100)
	checkTime(t, "live DisabledAt", live.DisabledAt, 0)
	checkTime(t, "live DestroyedAt", live.DestroyedAt, 0)
	checkTime(t, "destroyed DisabledAt", gone.DisabledAt, 300)
	checkTime(t, "destroyed DestroyedAt", gone.DestroyedAt, 400)

	if empty := ListKeys(&pb.TenantDEKListKeysResponse{}); empty.Keys == nil || len(empty.Keys) != 0 {
		t.Fatalf("empty list = %#v, want a non-nil empty slice", empty.Keys)
	}
}

// TestCallerSendsKeyName: every verb that takes a key name puts it, and the
// tenant, on the wire.
func TestCallerSendsKeyName(t *testing.T) {
	c := &dekClient{statusResp: &pb.TenantDEKStatusResponse{}}
	caller := newCaller(c)
	ctx := context.Background()
	keyring := &transport.TenantDEKRequest{TenantID: "acme", KeyName: "billing"}
	key := &transport.TenantDEKKeyRequest{TenantID: "acme", KeyName: "billing"}

	_, errStatus := caller.Status(ctx, keyring)
	_, errRotate := caller.Rotate(ctx, keyring)
	_, errEncrypt := caller.Encrypt(ctx, &transport.TenantDEKEncryptRequest{TenantID: "acme", KeyName: "billing"})
	_, errDecrypt := caller.Decrypt(ctx, &transport.TenantDEKDecryptRequest{TenantID: "acme", KeyName: "billing"})
	created, errCreate := caller.CreateKey(ctx, key)
	disabled, errDisable := caller.DisableKey(ctx, key)
	destroyed, errDestroy := caller.DestroyKey(ctx, key)
	for verb, sent := range map[string]struct {
		err error
		req interface {
			GetTenantId() string
			GetKeyName() string
		}
	}{
		"status":  {errStatus, c.statusReq},
		"rotate":  {errRotate, c.rotateReq},
		"encrypt": {errEncrypt, c.encryptReq},
		"decrypt": {errDecrypt, c.decryptReq},
		"create":  {errCreate, c.createReq},
		"disable": {errDisable, c.disableReq},
		"destroy": {errDestroy, c.destroyReq},
	} {
		if sent.err != nil || sent.req.GetTenantId() != "acme" || sent.req.GetKeyName() != "billing" {
			t.Errorf("%s: err=%v tenant=%q key=%q", verb, sent.err, sent.req.GetTenantId(), sent.req.GetKeyName())
		}
	}
	if t.Failed() {
		return
	}
	if created.Name != "billing" || created.CurrentVersion != 1 {
		t.Errorf("CreateKey = %+v", created)
	}
	checkTime(t, "DisabledAt", disabled.DisabledAt, 300)
	checkTime(t, "DestroyedAt", destroyed.DestroyedAt, 400)

	list, err := caller.ListKeys(ctx, &transport.TenantDEKRequest{TenantID: "acme"})
	if err != nil || c.listReq.GetTenantId() != "acme" || len(list.Keys) != 2 || list.Keys[1].Name != "payments" {
		t.Errorf("ListKeys = %+v, %v; req=%v", list, err, c.listReq)
	}
}

func checkTime(t *testing.T, field string, got *time.Time, wantUnix int64) {
	t.Helper()
	if wantUnix == 0 {
		if got != nil {
			t.Fatalf("%s = %v, want nil", field, got)
		}
		return
	}
	if got == nil || got.Unix() != wantUnix || got.Location() != time.UTC {
		t.Fatalf("%s = %v, want unix %d UTC", field, got, wantUnix)
	}
}
