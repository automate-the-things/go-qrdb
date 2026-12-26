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

package transport

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// TestPlacementPolicyRefusals_RoundTrip: each placement-policy refusal a
// server sends as a reason and its metadata is rebuilt by RefusalError as the
// same typed error, so errors.As matches it on every transport.
func TestPlacementPolicyRefusals_RoundTrip(t *testing.T) {
	cases := []struct {
		reason string
		err    interface {
			error
			Metadata() map[string]string
		}
		text []string
	}{
		{
			reason: ReasonPlacementPolicyRefused,
			err:    &PlacementPolicyRefusedError{Tenant: "acme", Epoch: 3, Reason: "signer not trusted"},
			text:   []string{"acme", "epoch 3", "signer not trusted"},
		},
		{
			reason: ReasonPlacementPolicyEpochConflict,
			err:    &PlacementPolicyEpochConflictError{Tenant: "acme", Epoch: 5, Current: 2},
			text:   []string{"acme", "epoch 2", "epoch 5"},
		},
		{
			reason: ReasonPlacementPolicyTooFewNodes,
			err:    &PlacementPolicyTooFewNodesError{Tenant: "acme", Epoch: 1, Admitted: 2, Needed: 3},
			text:   []string{"acme", "admits 2", "needs 3"},
		},
		{
			reason: ReasonPlacementPolicyTenantMismatch,
			err:    &PlacementPolicyTenantMismatchError{Tenant: "acme", Policy: "globex"},
			text:   []string{"names tenant globex", "not acme"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			for _, s := range tc.text {
				if !strings.Contains(tc.err.Error(), s) {
					t.Errorf("Error() = %q, want it to contain %q", tc.err.Error(), s)
				}
			}
			got := RefusalError(tc.reason, tc.err.Metadata())
			if got == nil {
				t.Fatalf("RefusalError(%q) = nil, want %T", tc.reason, tc.err)
			}
			if !reflect.DeepEqual(got, error(tc.err)) {
				t.Fatalf("RefusalError(%q) = %#v, want %#v", tc.reason, got, tc.err)
			}
			target := reflect.New(reflect.TypeOf(tc.err)).Interface()
			if !errors.As(got, target) {
				t.Fatalf("errors.As(%T) did not match the rebuilt error", tc.err)
			}
		})
	}
}

// TestPlacementPolicyRefusals_MalformedMetadata: a number that is missing or
// not decimal decodes as 0 rather than failing the rebuild.
func TestPlacementPolicyRefusals_MalformedMetadata(t *testing.T) {
	md := map[string]string{"tenant": "acme", "epoch": "x", "current": "-1", "admitted": "two", "needed": ""}
	if got, want := PlacementPolicyEpochConflictFromMetadata(md), (&PlacementPolicyEpochConflictError{Tenant: "acme"}); !reflect.DeepEqual(got, error(want)) {
		t.Fatalf("PlacementPolicyEpochConflictFromMetadata = %#v, want %#v", got, want)
	}
	if got, want := PlacementPolicyTooFewNodesFromMetadata(md), (&PlacementPolicyTooFewNodesError{Tenant: "acme"}); !reflect.DeepEqual(got, error(want)) {
		t.Fatalf("PlacementPolicyTooFewNodesFromMetadata = %#v, want %#v", got, want)
	}
}

// TestSetTenantPlacementPolicyRequest_Validate: every transport refuses the
// same malformed requests before sending them.
func TestSetTenantPlacementPolicyRequest_Validate(t *testing.T) {
	var nilReq *SetTenantPlacementPolicyRequest
	if err := nilReq.Validate(); !errors.As(err, new(*NilRequestError)) {
		t.Fatalf("nil request: Validate = %v, want *NilRequestError", err)
	}
	for _, tc := range []struct {
		name  string
		req   SetTenantPlacementPolicyRequest
		field string
	}{
		{"no tenant", SetTenantPlacementPolicyRequest{Policy: []byte(`{"tenant":"acme"}`)}, "tenant_id"},
		{"no policy", SetTenantPlacementPolicyRequest{TenantID: "acme"}, "policy"},
		{"policy not JSON", SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: []byte("{")}, "policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.req.Validate()
			var pe *PlacementPolicyRequestError
			if !errors.As(err, &pe) || pe.Field != tc.field {
				t.Fatalf("Validate = %v, want *PlacementPolicyRequestError{Field: %q}", err, tc.field)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("Error() = %q, want it to name %q", err.Error(), tc.field)
			}
		})
	}

	mismatch := &SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: []byte(`{"tenant":"globex"}`)}
	var me *PlacementPolicyTenantMismatchError
	if err := mismatch.Validate(); !errors.As(err, &me) || me.Tenant != "acme" || me.Policy != "globex" {
		t.Fatalf("Validate of another tenant's policy = %v, want *PlacementPolicyTenantMismatchError{acme, globex}", err)
	}

	ok := &SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: []byte(`{"tenant":"acme","epoch":1}`)}
	if err := ok.Validate(); err != nil {
		t.Fatalf("Validate of a well-formed request = %v, want nil", err)
	}
}
