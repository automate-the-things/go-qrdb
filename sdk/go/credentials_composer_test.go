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

package sdk_test

import (
	"errors"
	"testing"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// TestCredentialComposer_SDKOnlyImport pins Codex round 1 on #1548: an SDK
// composer builds a rotation policy, reads a policy status and handles a
// migration conflict with only the sdk/go import.
func TestCredentialComposer_SDKOnlyImport(t *testing.T) {
	policy := sdk.RotationPolicy{Enabled: true, Interval: 24 * time.Hour, RetainVersions: 3}
	status := sdk.CredentialRotationPolicyStatus{Policy: policy}
	if status.Policy != policy {
		t.Fatalf("status policy = %+v, want %+v", status.Policy, policy)
	}

	var err error = &sdk.CredentialMigrationConflictError{Name: "db-pass", Value: true}
	var conflict *sdk.CredentialMigrationConflictError
	if !errors.As(err, &conflict) || conflict.Name != "db-pass" || !conflict.Value {
		t.Fatalf("errors.As(%v) = %+v", err, conflict)
	}

	for _, how := range []sdk.MigrationResolution{sdk.MigrationImport, sdk.MigrationDiscard} {
		if how == "" {
			t.Fatal("empty migration resolution constant")
		}
	}
	if sdk.MigrationImport == sdk.MigrationDiscard {
		t.Fatal("migration resolutions are not distinct")
	}
}
