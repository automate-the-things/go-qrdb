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
	"errors"
	"testing"
)

func TestInitFlags_Environment(t *testing.T) {
	t.Setenv("QRDB_BARRIER_STRATEGY", "shamir")
	t.Setenv("QRDB_SHARES", "5")
	t.Setenv("QRDB_THRESHOLD", "3")
	t.Setenv("QRDB_SO_USERNAME", "")

	cmd := newInitCmd()
	if err := cmd.ParseFlags([]string{"--admin-generate", "--threshold=2"}); err != nil {
		t.Fatal(err)
	}
	if err := cmd.PreRunE(cmd, nil); err != nil {
		t.Fatalf("PreRunE: %v", err)
	}
	for name, want := range map[string]string{
		"barrier-strategy": "shamir", "shares": "5", "threshold": "2", "so-username": "",
	} {
		if got := cmd.Flag(name).Value.String(); got != want {
			t.Errorf("--%s = %q, want %q", name, got, want)
		}
	}

	t.Setenv("QRDB_SHARES", "many")
	cmd = newInitCmd()
	var invalid *InvalidArgError
	if err := cmd.PreRunE(cmd, nil); !errors.As(err, &invalid) || invalid.Arg != "shares" {
		t.Errorf("PreRunE = %v, want shares refused", err)
	}
}
