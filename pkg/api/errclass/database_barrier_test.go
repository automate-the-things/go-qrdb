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
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_DatabaseBarrierRequestRefusals pins the per-database barrier
// refusals a create or update can meet. Each is decided by the request
// against the database's own configuration, never a server fault, so none may
// answer Internal (they answered 500 on REST).
func TestClassify_DatabaseBarrierRequestRefusals(t *testing.T) {
	cases := []struct {
		err  error
		want Class
	}{
		// A barrier asked for on the shared default store, which has no key
		// of its own: the configuration refusing the feature.
		{&database.SharedStoreBarrierUnsupportedError{Name: "orders", Backend: database.BackendPebble}, Unprocessable},
		// A barrier strategy per-database barriers do not implement.
		{&database.UnsupportedBarrierStrategyError{Mode: "shamir"}, InvalidArgument},
		// Turning an existing database's barrier on or off would need a data
		// migration this release does not perform.
		{&database.BarrierMigrationNotSupportedError{Name: "orders", Direction: "enable"}, FailedPrecondition},
		// Shamir custody of a database barrier.
		{&database.ShamirSecretNotAllowedError{Name: "vault"}, InvalidArgument},
		{&database.ShamirCustodyNotConfiguredError{Name: "vault"}, FailedPrecondition},
		{&database.NotShamirBarrierError{Name: "plain"}, FailedPrecondition},
		// An object-storage database on a seal-enabled node: the node's
		// configuration refuses it, so neither a 500 nor gRPC Internal.
		{&database.SealedNodeBackendError{Name: "blobs", Backend: database.BackendObjstore}, FailedPrecondition},
<<<<<<< b005babfe658c98c8ec7ab20e1ac507af9b38f60
		{&database.SingleWriterBackendError{Name: "blobs", Backend: database.BackendObjstore}, FailedPrecondition},
		{fmt.Errorf("open: %w", &database.SingleWriterBackendError{Name: "blobs", Backend: database.BackendObjstore}), FailedPrecondition},
=======
		// An object-storage record this node does not serve (single
		// writer): a deployment precondition, never Unclassified.
		{&database.SingleWriterBackendError{Name: "blobs", Backend: database.BackendObjstore}, FailedPrecondition},
>>>>>>> 153417f3df2084eaf47b45cf2ae4e7ebccb0015c
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("Classify(%T) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// TestClassify_BarrierStoreUnavailable pins that a verifiable-log call whose
// barrier tenant's sealed store is not reachable on the node is Unavailable on
// every transport.
func TestClassify_BarrierStoreUnavailable(t *testing.T) {
	if got := Classify(&service.BarrierStoreUnavailableError{TenantID: "acme"}); got != Unavailable {
		t.Errorf("Classify(BarrierStoreUnavailableError) = %v, want %v", got, Unavailable)
	}
}

// TestClassify_BarrierSealedError pins that a call to a sealed barrier
// database, a verifiable-log call included, is Unavailable on every
// transport.
func TestClassify_BarrierSealedError(t *testing.T) {
	err := &service.BarrierSealedError{TenantID: "acme", Database: "secure"}
	if got := Classify(err); got != Unavailable {
		t.Errorf("Classify(%T) = %v, want %v", err, got, Unavailable)
	}
}
