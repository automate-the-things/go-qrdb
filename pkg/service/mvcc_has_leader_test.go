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

package service

import (
	"errors"
	"testing"
)

// TestMVCCKVService_HasLeader proves the MVCC service answers from its own
// host and shard, and that wrappers report through to it.
func TestMVCCKVService_HasLeader(t *testing.T) {
	cases := []struct {
		name   string
		leader func(uint64) (uint64, bool, error)
		want   bool
	}{
		{"leader known", func(uint64) (uint64, bool, error) { return 1, true, nil }, true},
		{"election in progress", func(uint64) (uint64, bool, error) { return 0, false, nil }, false},
		{"shard unknown", func(uint64) (uint64, bool, error) { return 0, false, errors.New("no shard") }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var asked uint64
			host := &mockHost{getLeaderIDFn: func(id uint64) (uint64, bool, error) {
				asked = id
				return tc.leader(id)
			}}
			svc := NewMVCCKVService(host, 42)
			if got := ReportsLeader(svc); got != tc.want {
				t.Fatalf("ReportsLeader = %v, want %v", got, tc.want)
			}
			if asked != 42 {
				t.Fatalf("LeaderID asked for shard %d, want 42", asked)
			}
			confined := &hardConfinedMVCC{mvcc: svc}
			if got := confined.HasLeader(); got != tc.want {
				t.Fatalf("hardConfinedMVCC.HasLeader = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestReportsLeader_NeedsPositiveReport proves only a positive report counts:
// a missing service, a nil service and one that cannot report all answer no
// leader, alone and through a wrapper.
func TestReportsLeader_NeedsPositiveReport(t *testing.T) {
	var nilSvc *MVCCKVService
	cases := []struct {
		name string
		svc  any
	}{
		{"nil", nil},
		{"nil MVCC service", nilSvc},
		{"cannot report", struct{}{}},
		{"no host", &MVCCKVService{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if ReportsLeader(tc.svc) {
				t.Fatal("ReportsLeader = true, want no leader")
			}
		})
	}
	if (&hardConfinedMVCC{}).HasLeader() {
		t.Fatal("hardConfinedMVCC over no service: want no leader")
	}
}
