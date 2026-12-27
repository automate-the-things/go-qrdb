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
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

// newCredentialKeyCmds returns the commands for the data key that seals the
// stored credentials: rewrap-key and key-status.
func newCredentialKeyCmds() []*cobra.Command {
	return []*cobra.Command{
		newCredentialRewrapKeyCmd(),
		newCredentialKeyStatusCmd(),
	}
}

func newCredentialRewrapKeyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "rewrap-key",
		Short: "Wrap the credential data key again with the key wrapper of the node that serves the call",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			keys, err := client.CredentialKeys()
			if err != nil {
				return err
			}
			if err := keys.RewrapCredentialKey(cmd.Context()); err != nil {
				return err
			}
			_, _ = fmt.Fprintln(outputWriter, "credential data key rewrapped")
			return nil
		},
	}
}

func newCredentialKeyStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "key-status",
		Short: "List the wrapper name and time of every wrapping of the credential data key (never key material)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			keys, err := client.CredentialKeys()
			if err != nil {
				return err
			}
			resp, err := keys.CredentialKeyStatus(cmd.Context())
			if err != nil {
				return err
			}
			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				w := tabwriter.NewWriter(outputWriter, 0, 0, 2, ' ', 0)
				_, _ = fmt.Fprintln(w, "REPLICA\tTENANT\tWRAPPER\tWRAPPED AT")
				for _, k := range resp.Wrappings {
					tenant := k.TenantID
					if tenant == "" {
						tenant = "-"
					}
					_, _ = fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", k.ReplicaID, tenant, k.Wrapper, k.CreatedAt.UTC().Format(time.RFC3339))
				}
				return w.Flush()
			}
		},
	}
}
