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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestClassify_PolicyErrors pins the class of every ABAC policy service
// error, bare and wrapped.
func TestClassify_PolicyErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want Class
	}{
		{"invalid", &service.PolicyInvalidError{Name: "p", Reason: "compile"}, InvalidArgument},
		{"not found", &service.PolicyNotFoundError{Tenant: "acme", Name: "p"}, NotFound},
		{"exists", &service.PolicyExistsError{Tenant: "acme", Name: "p"}, AlreadyExists},
		{"conflict", &service.PolicyConflictError{Tenant: "acme", Name: "p"}, Aborted},
		{"cross tenant", &service.PolicyCrossTenantError{CallerTenant: "acme", RequestedTenant: "other"}, PermissionDenied},
		{"corrupt", &service.PolicyCorruptError{Tenant: "acme", Key: "k", Err: errors.New("bad json")}, DataLoss},
		{"unsupported store", &service.PolicyStoreUnsupportedError{Tenant: "acme"}, Unimplemented},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.want {
				t.Fatalf("Classify(%T) = %v, want %v", tc.err, got, tc.want)
			}
			if got := Classify(fmt.Errorf("wrapped: %w", tc.err)); got != tc.want {
				t.Fatalf("Classify(wrapped %T) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestClassify_PolicyCorruptWinsOverInvalid pins that a corrupt record whose
// cause is an invalid-name error is DataLoss, not InvalidArgument: it is
// persisted state, not a request the caller could fix.
func TestClassify_PolicyCorruptWinsOverInvalid(t *testing.T) {
	err := &service.PolicyCorruptError{Tenant: "acme", Key: "k", Err: &service.PolicyInvalidError{Name: "x", Reason: "record name does not match its key"}}
	if got := Classify(err); got != DataLoss {
		t.Fatalf("Classify = %v, want DataLoss", got)
	}
}
