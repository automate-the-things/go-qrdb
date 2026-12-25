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
