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

package ceremony

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// authCause returns the server-side cause of a refused submission: the
// verifier's error a *seal.HolderAuthenticationError keeps for the log and
// audit. The error itself is opaque and does not unwrap to it.
func authCause(t *testing.T, err error) error {
	t.Helper()
	var authErr *seal.HolderAuthenticationError
	if !errors.As(err, &authErr) {
		t.Fatalf("got %v, want *seal.HolderAuthenticationError", err)
	}
	return authErr.Err
}

// requireAuthRefused fails unless err is a refused submission, whatever its
// server-side cause -- the decoy cases, whose cause depends on how the
// stranger's answer is wrong.
func requireAuthRefused(t *testing.T, err error) {
	t.Helper()
	if cause := authCause(t, err); cause == nil {
		t.Fatal("refused submission carries no cause")
	}
}

// requireAuthCause fails unless err is a refused submission whose server-side
// cause is target.
func requireAuthCause(t *testing.T, err, target error, msgAndArgs ...any) {
	t.Helper()
	if cause := authCause(t, err); !errors.Is(cause, target) {
		t.Fatalf("submission refused for %v, want %v %v", cause, target, msgAndArgs)
	}
}
