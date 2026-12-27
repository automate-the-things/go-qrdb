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

//go:build !integration

package lifecycle

import (
	"errors"
	"strings"
	"testing"
)

// TestWrappedErrors_MessageAndUnwrap proves each wrapping lifecycle error
// names its stage, carries its cause's message and unwraps to the cause.
func TestWrappedErrors_MessageAndUnwrap(t *testing.T) {
	cause := errors.New("underlying cause")
	cases := []struct {
		name  string
		err   error
		stage string
	}{
		{"barrier service", &BarrierServiceError{Err: cause}, "barrier service initialization failed"},
		{"database catalog", &DatabaseCatalogError{Err: cause}, "database catalog initialization failed"},
		{"rag chunk defaults", &RAGChunkDefaultsError{Err: cause}, "rag chunking defaults invalid"},
		{"node identity", &NodeIdentityError{Reason: "no certificate", Err: cause}, "node identity: no certificate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.err.Error()
			if !strings.Contains(msg, tc.stage) || !strings.Contains(msg, cause.Error()) {
				t.Fatalf("Error() = %q; want it to name %q and the cause", msg, tc.stage)
			}
			if !errors.Is(tc.err, cause) {
				t.Fatalf("errors.Is(%T, cause) = false; want it to unwrap to the cause", tc.err)
			}
		})
	}
}

// TestNodeIdentityError_WithoutCause proves a node identity refusal with no
// underlying error reports only its reason and unwraps to nothing.
func TestNodeIdentityError_WithoutCause(t *testing.T) {
	err := &NodeIdentityError{Reason: "no certificate"}
	if got, want := err.Error(), "lifecycle: node identity: no certificate"; got != want {
		t.Fatalf("Error() = %q; want %q", got, want)
	}
	if err.Unwrap() != nil {
		t.Fatalf("Unwrap() = %v; want nil", err.Unwrap())
	}
}
