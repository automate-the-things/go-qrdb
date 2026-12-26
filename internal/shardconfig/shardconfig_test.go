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

package shardconfig

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

func TestFromRaft(t *testing.T) {
	on, off := qrdbconfig.BoolPtr(true), qrdbconfig.BoolPtr(false)
	for _, tc := range []struct {
		name                   string
		lease, quorum          *bool
		wantLease, wantQuorum  bool
		snap, overhead, memLog uint64
		wantInvalid            bool
	}{
		{name: "unset is on", wantLease: true, wantQuorum: true},
		{name: "on", lease: on, quorum: on, wantLease: true, wantQuorum: true, snap: 40, overhead: 10, memLog: 1 << 20},
		{name: "lease off", lease: off, wantQuorum: true},
		{name: "both off", lease: off, quorum: off},
		{name: "lease without quorum is refused", quorum: off, wantLease: true, wantInvalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := FromRaft(qrdbconfig.RaftConfig{
				SnapshotEntries: tc.snap, CompactionOverhead: tc.overhead, MaxInMemLogSize: tc.memLog,
				LeaseRead: tc.lease, CheckQuorum: tc.quorum,
			})
			if got.LeaseRead != tc.wantLease {
				t.Errorf("LeaseRead = %v, want %v", got.LeaseRead, tc.wantLease)
			}
			if got.CheckQuorum == nil || *got.CheckQuorum != tc.wantQuorum {
				t.Errorf("CheckQuorum = %v, want %v", got.CheckQuorum, tc.wantQuorum)
			}
			if got.SnapshotEntries != tc.snap || got.CompactionOverhead != tc.overhead || got.MaxInMemLogSize != tc.memLog {
				t.Errorf("snapshot, overhead, in-memory log = %d, %d, %d; want %d, %d, %d",
					got.SnapshotEntries, got.CompactionOverhead, got.MaxInMemLogSize, tc.snap, tc.overhead, tc.memLog)
			}
			got.ShardID, got.ReplicaID = 1, 1
			got.SetDefaults()
			if err := got.Validate(); (err != nil) != tc.wantInvalid {
				t.Errorf("Validate() = %v, want an error: %v", err, tc.wantInvalid)
			}
		})
	}
}
