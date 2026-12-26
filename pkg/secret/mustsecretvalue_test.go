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

package secret_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

// mustSecretValue is secret.NewSecretValue for tests that construct a fixture
// they already know must seal successfully — the vast majority of this
// package's tests. NewSecretValue started returning an error alongside its
// *SecretValue (go-qrdb#114 review: a swallowed sealing failure let a
// credential silently become empty), and this keeps every call site that
// only cares about the happy path from repeating the same three-line check.
// A test that specifically drives the ERROR path calls secret.NewSecretValue
// directly instead of through this helper.
func mustSecretValue(t *testing.T, raw string, value []byte, strategy secret.ResolvedStrategy) *secret.SecretValue {
	t.Helper()
	sv, err := secret.NewSecretValue(t.Context(), raw, value, strategy)
	if err != nil {
		t.Fatalf("secret.NewSecretValue(%q, ..., %v): %v", raw, strategy, err)
	}
	return sv
}
