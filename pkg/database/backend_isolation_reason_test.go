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

package database

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestBackendIsolationConflict_ReasonByBackend pins OD-7 as reworded by
// ruling 1888 (QR-9e): the refusal ResolveBinding returns for a file or
// objstore database of a volume- or raft-isolated tenant carries the typed
// reason, and its message names every reason that applies -- for objstore
// both of OD-7's: key names leak, and the data leaves the tenant's root.
func TestBackendIsolationConflict_ReasonByBackend(t *testing.T) {
	tests := []struct {
		backend  BackendType
		reason   BackendIsolationReason
		mentions []string
		absent   []string
	}{
		{
			backend:  BackendFile,
			reason:   BackendIsolationKeyNamesVisible,
			mentions: []string{"exposes key names outside the encryption"},
			absent:   []string{"data root"},
		},
		{
			backend:  BackendObjstore,
			reason:   BackendIsolationKeyNamesVisibleDataOutsideRoot,
			mentions: []string{"exposes key names outside the encryption", "places data outside the data root"},
		},
	}
	for _, isolation := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		for _, tc := range tests {
			t.Run(string(isolation)+"/"+string(tc.backend), func(t *testing.T) {
				_, err := ResolveBinding(&DatabaseConfig{Name: "app", Backend: tc.backend}, bindTenant(isolation),
					BindingNode{DataDir: bindNodeDir, RaftMode: true})
				var conflict *BackendIsolationConflictError
				if !errors.As(err, &conflict) {
					t.Fatalf("ResolveBinding = %v, want *BackendIsolationConflictError", err)
				}
				if conflict.Reason != tc.reason {
					t.Fatalf("Reason = %q, want %q", conflict.Reason, tc.reason)
				}
				msg := conflict.Error()
				for _, want := range append(tc.mentions, string(isolation)+`"-isolated tenant`) {
					if !strings.Contains(msg, want) {
						t.Fatalf("Error() = %q, want it to name %q", msg, want)
					}
				}
				for _, not := range tc.absent {
					if strings.Contains(msg, not) {
						t.Fatalf("Error() = %q, must not name %q", msg, not)
					}
				}
			})
		}
	}
}

// TestBackendIsolationConflict_MetadataRoundTrip: the structured-refusal
// metadata every transport carries rebuilds the error, reason included.
func TestBackendIsolationConflict_MetadataRoundTrip(t *testing.T) {
	for _, reason := range []BackendIsolationReason{
		BackendIsolationKeyNamesVisible,
		BackendIsolationKeyNamesVisibleDataOutsideRoot,
		BackendIsolationNotSealedUnderTenantKey,
	} {
		want := &BackendIsolationConflictError{Name: "blobs", Backend: BackendObjstore, Isolation: "volume", Reason: reason}
		md := want.Metadata()
		if md["reason"] != string(reason) {
			t.Fatalf("Metadata()[reason] = %q, want %q", md["reason"], reason)
		}
		if got := BackendIsolationConflictFromMetadata(md); !reflect.DeepEqual(got, want) {
			t.Fatalf("FromMetadata = %#v, want %#v", got, want)
		}
		if _, ok := backendIsolationReasonText[reason]; !ok {
			t.Fatalf("reason %q has no message clause", reason)
		}
	}
}
