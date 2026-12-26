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
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newCredentialLifecycleCmds returns the credential lifecycle subcommands:
// soft-delete, undelete, destroy, metadata and describe.
func newCredentialLifecycleCmds() []*cobra.Command {
	return []*cobra.Command{
		newCredentialSoftDeleteCmd(),
		newCredentialUndeleteCmd(),
		newCredentialDestroyCmd(),
		newCredentialMetadataCmd(),
		newCredentialDescribeCmd(),
	}
}

func newCredentialSoftDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "soft-delete <name>",
		Short: "Mark a credential deleted and keep its versions; reads are refused until undelete",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			if err := lc.CredentialSoftDelete(cmd.Context(),
				&transport.CredentialSoftDeleteRequest{Name: args[0]}); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(outputWriter, "credential %s soft-deleted\n", args[0])
			return nil
		},
	}
}

func newCredentialUndeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "undelete <name>",
		Short: "Make a soft-deleted credential live again",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			if err := lc.CredentialUndelete(cmd.Context(),
				&transport.CredentialUndeleteRequest{Name: args[0]}); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(outputWriter, "credential %s undeleted\n", args[0])
			return nil
		},
	}
}

func newCredentialDestroyCmd() *cobra.Command {
	var flagVersions []uint
	cmd := &cobra.Command{
		Use:   "destroy <name>",
		Short: "Wipe credential versions and keep their numbers; with no --version, every retained version",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			versions := make([]uint64, len(flagVersions))
			for i, v := range flagVersions {
				versions[i] = uint64(v)
			}
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			if err := lc.CredentialDestroyVersions(cmd.Context(),
				&transport.CredentialDestroyVersionsRequest{Name: args[0], Versions: versions}); err != nil {
				return err
			}
			if len(versions) == 0 {
				_, _ = fmt.Fprintf(outputWriter, "credential %s: every retained version destroyed\n", args[0])
				return nil
			}
			_, _ = fmt.Fprintf(outputWriter, "credential %s: version(s) %v destroyed\n", args[0], versions)
			return nil
		},
	}
	cmd.Flags().UintSliceVar(&flagVersions, "version", nil, "version to destroy (repeatable); omit to destroy every retained version")
	return cmd
}

func newCredentialMetadataCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "metadata",
		Short: "Read or replace a credential's metadata",
	}
	cmd.AddCommand(newCredentialMetadataSetCmd(), newCredentialMetadataGetCmd())
	return cmd
}

func newCredentialMetadataSetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "set <name> [key=value ...]",
		Short: "Replace a credential's metadata; no pairs clears it",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			md, err := parseMetadataPairs(args[1:])
			if err != nil {
				return err
			}
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			if err := lc.CredentialSetMetadata(cmd.Context(),
				&transport.CredentialSetMetadataRequest{Name: args[0], Metadata: md}); err != nil {
				return err
			}
			_, _ = fmt.Fprintf(outputWriter, "credential %s: metadata set (%d key(s))\n", args[0], len(md))
			return nil
		},
	}
}

func newCredentialMetadataGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <name>",
		Short: "Show a credential's metadata",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			resp, err := lc.CredentialDescribe(cmd.Context(),
				&transport.CredentialDescribeRequest{Name: args[0]})
			if err != nil {
				return err
			}
			switch outputFormat {
			case "json":
				return printJSON(resp.Metadata)
			case "yaml":
				return printYAML(resp.Metadata)
			default:
				printMetadataLines(resp.Metadata)
				return nil
			}
		},
	}
}

func newCredentialDescribeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "describe <name>",
		Short: "Show a credential's version, delete and destroy state and metadata (never its value)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			lc, err := client.CredentialLifecycle()
			if err != nil {
				return err
			}
			resp, err := lc.CredentialDescribe(cmd.Context(),
				&transport.CredentialDescribeRequest{Name: args[0]})
			if err != nil {
				return err
			}
			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				_, _ = fmt.Fprintf(outputWriter, "credential %s: current-version=%d", resp.Name, resp.CurrentVersion)
				if resp.DeletedAt != nil {
					_, _ = fmt.Fprintf(outputWriter, " deleted-at=%s", resp.DeletedAt.UTC().Format(time.RFC3339))
				}
				if len(resp.Destroyed) > 0 {
					_, _ = fmt.Fprintf(outputWriter, " destroyed=%v", resp.Destroyed)
				}
				_, _ = fmt.Fprintln(outputWriter)
				printMetadataLines(resp.Metadata)
				return nil
			}
		},
	}
}

// parseMetadataPairs parses key=value arguments into a metadata map.
func parseMetadataPairs(pairs []string) (map[string]string, error) {
	md := make(map[string]string, len(pairs))
	for _, p := range pairs {
		k, v, ok := strings.Cut(p, "=")
		if !ok || k == "" {
			return nil, &metadataPairError{Pair: p}
		}
		md[k] = v
	}
	return md, nil
}

// metadataPairError reports a metadata argument that is not key=value.
type metadataPairError struct {
	Pair string
}

func (e *metadataPairError) Error() string {
	return fmt.Sprintf("metadata argument %q is not key=value", e.Pair)
}

// printMetadataLines writes metadata as sorted "  key=value" lines.
func printMetadataLines(md map[string]string) {
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		_, _ = fmt.Fprintf(outputWriter, "  %s=%s\n", k, md[k])
	}
}
