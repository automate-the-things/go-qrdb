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

package errclass

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRefusal_systemNode: a vote refused to a node that is no system node and
// a withdrawal refused for a member are carried as structured refusals, and
// the metadata rebuilds the transport's typed error.
func TestRefusal_systemNode(t *testing.T) {
	for reason, tc := range map[string]struct{ err, want error }{
		transport.ReasonNotSystemNode: {
			&service.NotSystemNodeError{ShardID: 1, ReplicaID: 4},
			&transport.NotSystemNodeError{ShardID: 1, ReplicaID: 4},
		},
		transport.ReasonSystemNodeMember: {
			&service.SystemNodeMemberError{ShardID: 1, ReplicaID: 5},
			&transport.SystemNodeMemberError{ShardID: 1, ReplicaID: 5},
		},
	} {
		t.Run(reason, func(t *testing.T) {
			wrapped := fmt.Errorf("change the membership: %w", tc.err)
			got, md, ok := Refusal(wrapped)
			if !ok || got != reason {
				t.Fatalf("Refusal() = %q, %v; want %q, true", got, ok, reason)
			}
			if rebuilt := transport.RefusalError(got, md); !reflect.DeepEqual(rebuilt, tc.want) {
				t.Fatalf("metadata rebuilds %#v, want %#v", rebuilt, tc.want)
			}
			if class := Classify(wrapped); class != FailedPrecondition {
				t.Fatalf("Classify() = %v, want %v", class, FailedPrecondition)
			}
		})
	}
}
