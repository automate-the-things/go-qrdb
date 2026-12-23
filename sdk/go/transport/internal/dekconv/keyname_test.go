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

package dekconv

import (
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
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
