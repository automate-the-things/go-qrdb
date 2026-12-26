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
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRefusal_placementPolicy: each placement-policy refusal, wrapped as a
// service returns it, is carried as its structured refusal, the metadata
// rebuilds the transport's typed error, PlacementPolicyWireError hands an
// in-process caller that same error, and the class matches the table.
func TestRefusal_placementPolicy(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		reason string
		want   error
		class  Class
	}{
		{
			name:   "refused",
			err:    &placementpolicy.PolicyError{Tenant: "acme", Epoch: 2, Reason: "signer not trusted"},
			reason: transport.ReasonPlacementPolicyRefused,
			want:   &transport.PlacementPolicyRefusedError{Tenant: "acme", Epoch: 2, Reason: "signer not trusted"},
			class:  PermissionDenied,
		},
		{
			name:   "epoch conflict",
			err:    &placementpolicy.EpochConflictError{Tenant: "acme", Epoch: 4, Current: 2},
			reason: transport.ReasonPlacementPolicyEpochConflict,
			want:   &transport.PlacementPolicyEpochConflictError{Tenant: "acme", Epoch: 4, Current: 2},
			class:  Aborted,
		},
		{
			name:   "too few nodes",
			err:    &placementpolicy.TooFewNodesError{Tenant: "acme", Epoch: 1, Admitted: 1, Needed: 3},
			reason: transport.ReasonPlacementPolicyTooFewNodes,
			want:   &transport.PlacementPolicyTooFewNodesError{Tenant: "acme", Epoch: 1, Admitted: 1, Needed: 3},
			class:  InvalidArgument,
		},
		{
			name:   "tenant mismatch",
			err:    &placementpolicy.TenantMismatchError{Tenant: "acme", Policy: "globex"},
			reason: transport.ReasonPlacementPolicyTenantMismatch,
			want:   &transport.PlacementPolicyTenantMismatchError{Tenant: "acme", Policy: "globex"},
			class:  InvalidArgument,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := fmt.Errorf("set placement policy: %w", tc.err)
			reason, md, ok := Refusal(wrapped)
			if !ok || reason != tc.reason {
				t.Fatalf("Refusal() = %q, %v; want %q, true", reason, ok, tc.reason)
			}
			if got := transport.RefusalError(reason, md); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("metadata rebuilds %#v, want %#v", got, tc.want)
			}
			if got := PlacementPolicyWireError(wrapped); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("PlacementPolicyWireError() = %#v, want %#v", got, tc.want)
			}
			if got := Classify(wrapped); got != tc.class {
				t.Fatalf("Classify() = %v, want %v", got, tc.class)
			}
		})
	}
}

// TestPlacementPolicyWireError_other: an error that is no placement-policy
// refusal has no wire form.
func TestPlacementPolicyWireError_other(t *testing.T) {
	if got := PlacementPolicyWireError(errors.New("boom")); got != nil {
		t.Fatalf("PlacementPolicyWireError(other) = %v, want nil", got)
	}
	if got := PlacementPolicyWireError(&placementpolicy.PolicyExistsError{Tenant: "acme"}); got != nil {
		t.Fatalf("PlacementPolicyWireError(PolicyExistsError) = %v, want nil", got)
	}
}

// TestRefusal_placementPolicyCorruptRecord: a stored record that does not
// verify wraps the *PolicyError its verification met; it is the server's
// corruption -- Internal, with no placement refusal on the wire -- never the
// caller's PermissionDenied.
func TestRefusal_placementPolicyCorruptRecord(t *testing.T) {
	corrupt := fmt.Errorf("get placement policy: %w", &placementpolicy.CorruptRecordError{
		Key:    placementpolicy.Prefix + "acme",
		Reason: "stored policy does not verify",
		Err:    &placementpolicy.PolicyError{Tenant: "acme", Epoch: 1, Reason: "signature does not verify"},
	})
	if got := Classify(corrupt); got != Internal {
		t.Fatalf("Classify() = %v, want Internal", got)
	}
	if reason, _, ok := Refusal(corrupt); ok && reason == transport.ReasonPlacementPolicyRefused {
		t.Fatalf("Refusal() = %q; want no placement policy refusal", reason)
	}
	if got := PlacementPolicyWireError(corrupt); got != nil {
		t.Fatalf("PlacementPolicyWireError() = %#v, want nil", got)
	}
}
