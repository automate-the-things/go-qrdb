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

package main

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

// TestDatabaseKeyProviderCmds creates, seals, unseals and reads the status of a
// database whose key a provider releases.
func TestDatabaseKeyProviderCmds(t *testing.T) {
	dbs := servicetest.NewKeyedDatabases(t)
	dbs.Provider.SetCustody(seal.CustodyPlatform)
	run := func(args ...string) (string, error) {
		t.Helper()
		outputFormat = "table"
		return executeDatabaseCmd(t, dbs.Service, args...)
	}
	create := []string{
		"create", "vault", "--backend", "file", "--data-dir", t.TempDir(),
		"--barrier-strategy", servicetest.KeyedMode, "--barrier-key-ref", servicetest.KeyedRef,
	}

	if _, err := run(append(create, "--barrier-passphrase", "a-passphrase")...); err == nil {
		t.Fatal("create took a passphrase for a barrier whose key the provider releases")
	}
	if _, err := run(create...); err != nil {
		t.Fatalf("create: %v", err)
	}
	asked := dbs.Provider.Requests()
	if len(asked) == 0 || asked[len(asked)-1].KeyRef != servicetest.KeyedRef {
		t.Fatalf("requests to the provider = %+v, want one for %s", asked, servicetest.KeyedRef)
	}

	if _, err := run("seal", "vault"); err != nil {
		t.Fatalf("seal: %v", err)
	}
	if _, err := run("unseal", "vault", "--secret", "a-passphrase"); err == nil {
		t.Fatal("unseal took a secret for a barrier whose key the provider releases")
	}

	const reason = "pcr 7 mismatch on host-9"
	dbs.Provider.Refuse(reason)
	if _, err := run("unseal", "vault"); err == nil || strings.Contains(err.Error(), reason) {
		t.Fatalf("unseal of a refused key = %v, want an error without the provider's reason", err)
	}
	wantStatus(t, run, reason, "sealed:          true", "key_provider:    refused", "attempted_at:    20")

	dbs.Provider.Allow()
	if _, err := run("unseal", "vault"); err != nil {
		t.Fatalf("unseal: %v", err)
	}
	wantStatus(t, run, reason, "sealed:          false", "key_provider:    released",
		"custody:         "+seal.CustodyPlatform.String(), "attempted_at:    20")
}

// wantStatus requires every line of want in the status of the database vault,
// and hidden in none.
func wantStatus(t *testing.T, run func(...string) (string, error), hidden string, want ...string) {
	t.Helper()
	out, err := run("barrier-status", "vault")
	if err != nil {
		t.Fatalf("barrier-status: %v", err)
	}
	for _, line := range want {
		if !strings.Contains(out, line) {
			t.Errorf("barrier-status has no %q:\n%s", line, out)
		}
	}
	if strings.Contains(out, hidden) {
		t.Errorf("barrier-status shows the provider's reason:\n%s", out)
	}
}
