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
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// captureOutput sends command output to the returned buffer in format until
// the test ends.
func captureOutput(t *testing.T, format string) *bytes.Buffer {
	t.Helper()
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	var buf bytes.Buffer
	outputWriter, outputFormat = &buf, format
	return &buf
}

// executeProtectionCmd runs "<group> protection <args>" against a client that
// answers from the protectiontest reporter.
func executeProtectionCmd(t *testing.T, group *cobra.Command, format string, args ...string) (string, error) {
	t.Helper()
	reporter, _ := protectiontest.NewReporter(t)
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithProtectionReporter(reporter))
	require.NoError(t, err)
	sdkClient, err := sdk.NewClient(tr)
	require.NoError(t, err)
	oldClient := client
	t.Cleanup(func() {
		client = oldClient
		_ = sdkClient.Close()
	})
	client = sdkClient
	buf := captureOutput(t, format)
	group.SetOut(io.Discard)
	group.SetErr(io.Discard)
	group.SetArgs(append([]string{"protection"}, args...))
	err = group.ExecuteContext(t.Context())
	return buf.String(), err
}

func TestTenantProtectionCmd(t *testing.T) {
	out, err := executeProtectionCmd(t, newTenantCmd(), "table", protectiontest.Tenant)
	require.NoError(t, err)
	require.Equal(t, `Tenant:      acme
Node:        7
Barrier:     tenant/acme
Strategy:    passphrase
Key ref:     kms://owner-key
Custody:     owner
Raft log:    encrypted true
Credentials: local (provider go-qrdb, custody platform)
`, out)

	out, err = executeProtectionCmd(t, newTenantCmd(), "json", protectiontest.Tenant)
	require.NoError(t, err)
	var report transport.ProtectionReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	require.Equal(t, protectiontest.Tenant, report.Tenant)
	require.Equal(t, "kms://owner-key", report.Barrier.KeyRef)

	out, err = executeProtectionCmd(t, newTenantCmd(), "table", "absent")
	require.Error(t, err)
	require.Empty(t, out)
	_, err = executeProtectionCmd(t, newTenantCmd(), "table")
	require.Error(t, err, "the tenant id is required")
}

func TestVolumePoolProtectionCmd(t *testing.T) {
	out, err := executeProtectionCmd(t, newVolumePoolCmd(), "table", protectiontest.Pool)
	require.NoError(t, err)
	require.Equal(t, `Pool:        fast
Node:        7
Encrypted:   true
Cipher:      AES-256-XTS
Barrier:     node
Strategy:    passphrase
Custody:     owner
Opened by:   credential
`, out)

	out, err = executeProtectionCmd(t, newVolumePoolCmd(), "yaml", protectiontest.Pool)
	require.NoError(t, err)
	require.Contains(t, out, "AES-256-XTS")

	out, err = executeProtectionCmd(t, newVolumePoolCmd(), "table", "absent")
	require.Error(t, err)
	require.Empty(t, out)
	_, err = executeProtectionCmd(t, newVolumePoolCmd(), "table")
	require.Error(t, err, "the pool is required")
}

// A pool whose provider does not say whether it encrypts is not shown as
// either.
func TestPrintProtectionReport_UnstatedEncryptionIsUnknown(t *testing.T) {
	buf := captureOutput(t, "table")
	require.NoError(t, printProtectionReport(&transport.ProtectionReport{VolumePool: "fast", NodeID: "7"}))
	require.Equal(t, "Pool:        fast\nNode:        7\nEncrypted:   unknown\n", buf.String())
}
