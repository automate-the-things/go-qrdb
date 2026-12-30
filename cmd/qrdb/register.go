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

// newRegisterCmd creates the top-level "register" command: self-registration
// in a tenant whose registration mode is open. Like "enroll" it runs before
// its caller holds any credential, so it builds its own unauthenticated
// transport (newInvitationClient) instead of the ordinary connected client.
func newRegisterCmd() *cobra.Command {
	var (
		tenantID  string
		username  string
		email     string
		name      string
		csrFile   string
		certFile  string
		chainFile string
		outDir    string
	)

	cmd := &cobra.Command{
		Use:   "register",
		Short: "Create your own account in a tenant that is open to registration",
		Long: `Ask for a new account in a tenant whose registration mode is open
("qrdb tenant registration set <tenant> open"). This command makes no prior
connection and takes no --cert-file/--key-file: you hold no credential yet.
The account gets the tenant's built-in user role and nothing more.

  --csr FILE   submit an existing CSR (its key stays with whoever made it)
  (no --csr)   generate a fresh key here, write key.pem and cert.pem to --out
  --cert FILE  bring your own certificate over the CSR's key instead of
               letting the tenant's CA sign it (--chain for its intermediates)

An invite_only, unknown or inactive tenant refuses with one and the same
error, so a refusal does not tell whether the tenant exists. A tenant that
holds registrations for approval answers with a pending account and no
certificate.

--server and --transport select where to register: every transport carries
this verb (rest, grpc, quic, mcp and unix).`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var csrPEM, keyPEM []byte
			if csrFile != "" {
				data, err := os.ReadFile(csrFile)
				if err != nil {
					return &FileReadError{Path: csrFile, Err: err}
				}
				csrPEM = data
			} else {
				if outDir == "" {
					return &MissingOutDirError{Reason: "without --csr a key is generated here, and it is written only to --out"}
				}
				var err error
				if keyPEM, csrPEM, err = newClientKeyAndCSR(username); err != nil {
					return err
				}
			}

			var certPEM, chainPEM []byte
			if certFile != "" {
				var err error
				if certPEM, err = os.ReadFile(certFile); err != nil {
					return &FileReadError{Path: certFile, Err: err}
				}
				if chainFile != "" {
					if chainPEM, err = os.ReadFile(chainFile); err != nil {
						return &FileReadError{Path: chainFile, Err: err}
					}
				}
			}

			invitations, closeTransport, err := newInvitationClient(cmd)
			if err != nil {
				return err
			}
			defer func() { _ = closeTransport() }()

			res, err := invitations.Register(cmd.Context(), &transport.RegisterRequest{
				TenantID: tenantID,
				Username: username,
				Email:    email,
				Name:     name,
				CSRPEM:   string(csrPEM),
				CertPEM:  string(certPEM),
				ChainPEM: string(chainPEM),
			})
			if err != nil {
				return err
			}
			return finishRegistration(outDir, keyPEM, res)
		},
	}

	cmd.Flags().StringVar(&tenantID, "tenant-id", "", "The tenant to register in")
	_ = cmd.MarkFlagRequired("tenant-id")
	cmd.Flags().StringVar(&username, "username", "", "The account's username")
	_ = cmd.MarkFlagRequired("username")
	cmd.Flags().StringVar(&email, "email", "", "Optional: the account's email address")
	cmd.Flags().StringVar(&name, "name", "", "Optional: the account's display name")
	cmd.Flags().StringVar(&csrFile, "csr", "", "A PEM certificate signing request to submit, over a key of your own")
	cmd.Flags().StringVar(&certFile, "cert", "", "Optional: your own PEM certificate over the CSR's key, leaf first")
	cmd.Flags().StringVar(&chainFile, "chain", "", "Optional PEM intermediates for --cert")
	cmd.Flags().StringVar(&outDir, "out", "", "Output directory for cert.pem (and key.pem when the key is generated here)")

	return cmd
}

// isRegisterCmd reports whether cmd is the top-level "qrdb register", not a
// nested command of the same name such as "barrier officer register".
func isRegisterCmd(cmd *cobra.Command) bool {
	return cmd.Name() == "register" && cmd.HasParent() && cmd.Parent() == cmd.Root()
}

// finishRegistration reports the account Register created. A pending
// account has no certificate: only a generated key is written, so the
// registrant keeps it for when the account is approved.
func finishRegistration(outDir string, keyPEM []byte, res *transport.RegisterResult) error {
	if outputFormat == "json" || outputFormat == "yaml" {
		if outDir != "" {
			files := map[string][]byte{}
			if res.Certificate != nil {
				files["cert.pem"] = []byte(res.Certificate.CertPEM)
			}
			if keyPEM != nil {
				files["key.pem"] = keyPEM
			}
			if len(files) > 0 {
				if err := writePEMFiles(outDir, files); err != nil {
					return err
				}
			}
		}
		if outputFormat == "json" {
			return printJSON(res)
		}
		return printYAML(res)
	}

	if res.Pending || res.Certificate == nil {
		_, _ = fmt.Fprintf(outputWriter, "Account: %s (tenant %s)\n", res.Username, res.TenantID)
		_, _ = fmt.Fprintf(outputWriter, "User ID: %d\n", res.UserID)
		_, _ = fmt.Fprintln(outputWriter, "Status: pending (no certificate is bound until the account is approved)")
		if keyPEM != nil {
			if err := writePEMFiles(outDir, map[string][]byte{"key.pem": keyPEM}); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(outputWriter, "Private key written to %s\n", outDir+string(os.PathSeparator)+"key.pem")
		}
		return nil
	}
	_, _ = fmt.Fprintf(outputWriter, "User ID: %d\n", res.UserID)
	_, _ = fmt.Fprintln(outputWriter, "Status: active")
	if outDir != "" {
		_, _ = fmt.Fprintf(outputWriter, "Account: %s (tenant %s)\n", res.Username, res.TenantID)
	}
	return finishEnrolledCert(outDir, keyPEM, res.Certificate)
}
