//go:build !integration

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

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// TestCloseCLIClient_ClosesTheConnectedClient requires the CLI to close the
// client its root command connected once the command has run, so a QUIC
// connection is closed rather than left to the server's idle timeout.
func TestCloseCLIClient_ClosesTheConnectedClient(t *testing.T) {
	origClient, origBase := client, baseClient
	t.Cleanup(func() { client, baseClient = origClient, origBase })

	tr, err := embedded.New(&noopKVService{}, newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	client, baseClient = cl, cl

	closeCLIClient()

	if client != nil || baseClient != nil {
		t.Fatalf("closeCLIClient left client=%v baseClient=%v, want both nil", client, baseClient)
	}
	var closed *sdk.ClientClosedError
	if _, err := cl.DatabaseScoped("any"); !errors.As(err, &closed) {
		t.Fatalf("DatabaseScoped after closeCLIClient: err = %v, want ClientClosedError", err)
	}
}

// TestCloseCLIClient_NoClient requires closeCLIClient to be a no-op for a
// command that built no client (version, help, enroll).
func TestCloseCLIClient_NoClient(t *testing.T) {
	origClient, origBase := client, baseClient
	t.Cleanup(func() { client, baseClient = origClient, origBase })

	client, baseClient = nil, nil
	closeCLIClient()
}
