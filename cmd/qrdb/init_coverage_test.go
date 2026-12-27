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

//go:build !integration

// init_coverage_test.go checks what a successful runInit prints and sends, via a mock
// ceremony service that returns a successful CeremonyInitializeResponse.
package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// newTestRootCmdInit creates a root command that uses the ceremony service
// mock for CeremonyInitialize, allowing runInit success paths to be tested.
func newTestRootCmdInit() *cobra.Command {
	rootCmd := newRootCmd()

	rootCmd.PersistentPreRunE = func(cmd *cobra.Command, _ []string) error {
		if cmd.Name() == "version" || cmd.Name() == "help" {
			return nil
		}

		format, _ := cmd.Root().PersistentFlags().GetString("output")
		if err := validateOutputFormat(format); err != nil {
			return err
		}
		outputFormat = format

		svc := &mockCeremonyService{}
		tr, err := embedded.New(
			newMockKVService(),
			newMockAdminService(),
			embedded.WithCeremonyService(svc),
			embedded.WithCeremonyCA(&mockCeremonyCA{}),
		)
		if err != nil {
			return err
		}

		c, err := sdk.NewClient(tr)
		if err != nil {
			return err
		}

		if err := c.Connect(cmd.Context()); err != nil {
			return err
		}

		client = c
		return nil
	}

	return rootCmd
}

// ---------------------------------------------------------------------------
// runInit – success in each output format (json/yaml/table)
// ---------------------------------------------------------------------------

func TestRunInit_SuccessPath_Table(t *testing.T) {
	root := newTestRootCmdInit()
	out, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
	)
	if err != nil {
		t.Fatalf("runInit table: %v", err)
	}
	if !strings.Contains(out, "State:") {
		t.Errorf("expected State: in output, got: %q", out)
	}
}

func TestRunInit_SuccessPath_JSON(t *testing.T) {
	root := newTestRootCmdInit()
	out, err := executeCommand(root, "--output", "json", "init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
	)
	if err != nil {
		t.Fatalf("runInit json: %v", err)
	}
	if !strings.Contains(out, `"spki_pin": "abc123"`) {
		t.Errorf("output = %q, want the SPKI pin as JSON", out)
	}
}

func TestRunInit_SuccessPath_YAML(t *testing.T) {
	root := newTestRootCmdInit()
	out, err := executeCommand(root, "--output", "yaml", "init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
	)
	if err != nil {
		t.Fatalf("runInit yaml: %v", err)
	}
	if !strings.Contains(out, `spkipin: abc123`) {
		t.Errorf("output = %q, want the SPKI pin as YAML", out)
	}
}

func TestRunInit_WithSANs_Success(t *testing.T) {
	svc := &capturingCeremonyService{}
	root := newTestRootCmdWithOpts(newMockKVService(), newMockAdminService(),
		embedded.WithCeremonyService(svc), embedded.WithCeremonyCA(&mockCeremonyCA{}))
	_, err := executeCommand(root, "init",
		"--so-pin-file", testPINFile(t, "sopin"),
		"--user-pin-file", testPINFile(t, "userpin"),
		"--barrier-strategy", "none",
		"--admin-generate",
		"--sans", "host1.example.com,host2.example.com",
	)
	if err != nil {
		t.Fatalf("runInit with SANs: %v", err)
	}
	want := []string{"host1.example.com", "host2.example.com"}
	if svc.gotOpts == nil || !slices.Equal(svc.gotOpts.SANs, want) {
		t.Fatalf("ceremony options = %+v, want SANs %v", svc.gotOpts, want)
	}
}
