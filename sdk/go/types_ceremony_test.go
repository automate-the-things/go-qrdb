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
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

// fullInitializeOptions builds the options through the SDK alias with SOPin,
// UserPin, CredentialSealStrategy, Threshold, Policy and Officers set, so a field renamed or removed
// in pkg/ceremony fails this package's build rather than a consumer's.
func fullInitializeOptions(t testing.TB) InitializeOptions {
	t.Helper()
	return InitializeOptions{
		SOPin:                  pintest.Seal(t, "so-pin-1234"),
		UserPin:                pintest.Seal(t, "user-pin-5678"),
		CredentialSealStrategy: "passphrase",
		Threshold:              2,
		Policy:                 "designated",
		Officers: []OfficerConfig{
			{Username: "alice"},
			{Username: "bob"},
			{Username: "carol"},
		},
	}
}

// TestInitializeOptions_IsAnAliasNotACopy pins the alias to pkg/ceremony's
// type: a value built through the SDK is the value the ceremony takes.
func TestInitializeOptions_IsAnAliasNotACopy(t *testing.T) {
	if got, want := reflect.TypeFor[InitializeOptions](), reflect.TypeFor[ceremony.InitializeOptions](); got != want {
		t.Fatalf("InitializeOptions is %v, want an alias of %v", got, want)
	}
}

// TestInitializeOptions_EveryFieldThroughTheSDK checks every field set
// through the alias survives on pkg/ceremony's type.
func TestInitializeOptions_EveryFieldThroughTheSDK(t *testing.T) {
	var opts ceremony.InitializeOptions = fullInitializeOptions(t)

	so, user := pintest.String(context.Background(), opts.SOPin), pintest.String(context.Background(), opts.UserPin)
	if so != "so-pin-1234" || user != "user-pin-5678" {
		t.Errorf("PINs did not survive the alias: SOPin=%q UserPin=%q", so, user)
	}
	if opts.CredentialSealStrategy != "passphrase" {
		t.Errorf("CredentialSealStrategy = %q, want passphrase", opts.CredentialSealStrategy)
	}
	if opts.Threshold != 2 || opts.Policy != "designated" {
		t.Errorf("Threshold=%d Policy=%q, want 2 and designated", opts.Threshold, opts.Policy)
	}
	if len(opts.Officers) != 3 || opts.Officers[0].Username != "alice" {
		t.Errorf("Officers = %+v, want alice, bob, carol", opts.Officers)
	}
}
