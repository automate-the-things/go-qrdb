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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestClassify_RaftBackendRequiredRefusals pins that a raft-only option or the
// etcd protocol on a non-raft database -- refused at create and at
// update-raft / update-etcd -- is InvalidArgument on every transport, bare or
// wrapped, never Internal (they answered 500 on REST and code 13 on gRPC).
func TestClassify_RaftBackendRequiredRefusals(t *testing.T) {
	cases := []error{
		&database.RaftOptionsRequireRaftBackendError{Name: "orders", Backend: database.BackendMemory, Option: "raft"},
		&database.RaftOptionsRequireRaftBackendError{Name: "orders", Backend: database.BackendPebble, Option: "replicas"},
		&database.EtcdRequiresRaftBackendError{Name: "orders", Backend: database.BackendFile},
	}
	for _, err := range cases {
		if got := Classify(err); got != InvalidArgument {
			t.Errorf("Classify(%T) = %v, want %v", err, got, InvalidArgument)
		}
		wrapped := fmt.Errorf("update database: %w", err)
		if got := Classify(wrapped); got != InvalidArgument {
			t.Errorf("Classify(wrapped %T) = %v, want %v", err, got, InvalidArgument)
		}
	}
}
