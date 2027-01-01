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

package transport

import (
	"reflect"
	"strings"
	"testing"
)

// TestSystemNodeRefusals_RoundTrip: each system-node refusal a server sends
// as a reason and its metadata is rebuilt by RefusalError as the same typed
// error, and its text names the command that goes on from there.
func TestSystemNodeRefusals_RoundTrip(t *testing.T) {
	cases := []struct {
		reason string
		err    interface {
			error
			Metadata() map[string]string
		}
		text []string
	}{
		{ReasonNotSystemNode, &NotSystemNodeError{ShardID: 1, ReplicaID: 4}, []string{"replica 4", "shard 1", "member add-observer"}},
		{ReasonSystemNodeMember, &SystemNodeMemberError{ShardID: 1, ReplicaID: 5}, []string{"replica 5", "shard 1", "member remove"}},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			for _, text := range tc.text {
				if !strings.Contains(tc.err.Error(), text) {
					t.Errorf("Error() = %q, want it to contain %q", tc.err.Error(), text)
				}
			}
			if got := RefusalError(tc.reason, tc.err.Metadata()); !reflect.DeepEqual(got, error(tc.err)) {
				t.Fatalf("RefusalError(%q) = %#v, want %#v", tc.reason, got, tc.err)
			}
		})
	}
}
