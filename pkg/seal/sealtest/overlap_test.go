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

package sealtest

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

func TestPassphraseChangeInFlight_RefusesASecondChangeWhileHeld(t *testing.T) {
	ctx := t.Context()
	barrier, release := PassphraseChangeInFlight(t, "first", "second")

	err := barrier.ChangePassword(ctx, seal.MustCredentials(ctx, []byte("first")), seal.MustCredentials(ctx, []byte("third")))
	if !errors.Is(err, seal.ErrRootKeyWriteInProgress) {
		t.Fatalf("second ChangePassword = %v, want ErrRootKeyWriteInProgress", err)
	}
	release()
}

func TestPassphraseChangeInFlight_ReleaseLandsTheHeldChange(t *testing.T) {
	ctx := t.Context()
	barrier, release := PassphraseChangeInFlight(t, "first", "second")
	release()
	release()

	// The held change wrote "second" and gave up the rewrite: a change from
	// "first" is now a mismatch, and one from "second" goes through.
	err := barrier.ChangePassword(ctx, seal.MustCredentials(ctx, []byte("first")), seal.MustCredentials(ctx, []byte("third")))
	if !errors.Is(err, seal.ErrCredentialMismatch) {
		t.Fatalf("ChangePassword from the replaced passphrase = %v, want ErrCredentialMismatch", err)
	}
	if err := barrier.ChangePassword(ctx, seal.MustCredentials(ctx, []byte("second")), seal.MustCredentials(ctx, []byte("third"))); err != nil {
		t.Fatalf("ChangePassword from the held change's passphrase: %v", err)
	}
}
