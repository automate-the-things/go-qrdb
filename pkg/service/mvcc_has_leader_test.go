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
