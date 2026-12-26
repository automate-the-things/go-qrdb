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
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newCeremonyCmd returns the ceremony parent command with subcommands
// for initialization ceremony management.
func newCeremonyCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ceremony",
		Short: "Initialization ceremony management",
		Long:  "Manage the security officer initialization ceremony for key distribution.",
	}

	cmd.AddCommand(
		newCeremonyStatusCmd(),
		newCeremonySignCSRCmd(),
	)

	return cmd
}

// newCeremonyStatusCmd returns the ceremony status subcommand.
func newCeremonyStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show ceremony status",
		Long:  "Display the current state of the initialization ceremony.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			resp, err := client.Ceremony().CeremonyStatus(cmd.Context())
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				_, _ = fmt.Fprintf(outputWriter, "State:   %s\n", resp.State)
				_, _ = fmt.Fprintf(outputWriter, "SPKIPin: %s\n", resp.SPKIPin)
				return nil
			}
		},
	}
}

// newCeremonySignCSRCmd returns the ceremony sign-csr subcommand.
func newCeremonySignCSRCmd() *cobra.Command {
	var (
		username string
		soPin    pinInput
		csrFile  string
		role     string
	)

	cmd := &cobra.Command{
		Use:   "sign-csr",
		Short: "Sign a certificate signing request",
		Long: `Submit a CSR file for signing during or after the ceremony.

The Security Officer PIN is required and never comes from argv: on a
terminal it is prompted for without echo; otherwise pass --so-pin-file PATH
(a regular file owned by you, mode 0600 or stricter) or --so-pin-stdin.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			csrData, err := os.ReadFile(csrFile)
			if err != nil {
				return &FileReadError{Path: csrFile, Err: err}
			}
			pin, err := readPIN(cmd, &soPin, pinRequired)
			if err != nil {
				return err
			}
			defer pin.Wipe()

			resp, err := client.Ceremony().CeremonySignCSR(cmd.Context(), &transport.SignCSRInitRequest{
				Username: username,
				SOPin:    pin,
				CSRPEM:   string(csrData),
				Role:     role,
			})
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				_, _ = fmt.Fprintf(outputWriter, "CertPEM:\n%s\n", resp.CertPEM)
				return nil
			}
		},
	}

	cmd.Flags().StringVar(&username, "username", "", "Officer username")
	bindPINInput(cmd, &soPin, "so-pin", PINNameSO)
	cmd.Flags().StringVar(&csrFile, "csr-file", "", "Path to the CSR PEM file")
	cmd.Flags().StringVar(&role, "role", "", "Role for the signed certificate")
	_ = cmd.MarkFlagRequired("username")
	_ = cmd.MarkFlagRequired("csr-file")
	_ = cmd.MarkFlagRequired("role")

	return cmd
}
