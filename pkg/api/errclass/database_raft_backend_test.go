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
