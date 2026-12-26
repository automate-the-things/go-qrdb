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

package sdk

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// TestSDK_SeparationRefusalsAreReexported: an embedder (go-quicbaas) tells
// the compliance-mode refusals apart through sdk/go alone, and both answer
// 403 on every transport (go-qrdb#1129).
func TestSDK_SeparationRefusalsAreReexported(t *testing.T) {
	cases := []struct {
		name string
		err  error
		is   func(error) bool
	}{
		{"SORoleRequiredError", fmt.Errorf("roles:create: %w", &SORoleRequiredError{}), func(err error) bool {
			var e *SORoleRequiredError
			return errors.As(err, &e)
		}},
		{"SORoleConflictError", fmt.Errorf("roles assign: %w", &SORoleConflictError{TenantID: "t1"}), func(err error) bool {
			var e *SORoleConflictError
			return errors.As(err, &e) && e.TenantID == "t1"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.is(tc.err) {
				t.Fatalf("errors.As through the sdk alias did not match %v", tc.err)
			}
			if got := authmw.HTTPStatus(tc.err, http.StatusTeapot); got != http.StatusForbidden {
				t.Fatalf("HTTPStatus = %d, want 403", got)
			}
		})
	}
}
