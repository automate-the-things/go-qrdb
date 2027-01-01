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
	"time"

	"github.com/spf13/cobra"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// isCompletionCmd reports whether cmd is the root's direct "completion"
// child (cobra's built-in generator) or one of ITS direct children (bash,
// zsh, fish, powershell). Those only print a static script and must work
// with no daemon reachable. It is anchored exactly two levels below the
// root rather than walking the whole parent chain, so a command elsewhere in
// the tree that merely happens to be named "completion" does not also skip
// client construction.
func isCompletionCmd(cmd *cobra.Command) bool {
	if cmd == nil {
		return false
	}
	root := cmd.Root()
	if cmd == root {
		return false
	}
	parent := cmd.Parent()
	if parent == nil {
		return false
	}
	if parent == root && cmd.Name() == "completion" {
		return true
	}
	return parent.Parent() == root && parent.Name() == "completion"
}

// offlineAnnotation marks a command that reads and writes local files only:
// the root builds no client for it.
const offlineAnnotation = "qrdb.offline"

// isOfflineCmd reports whether cmd is marked offlineAnnotation.
func isOfflineCmd(cmd *cobra.Command) bool {
	return cmd.Annotations[offlineAnnotation] == "true"
}

// validLogLevels is the set of supported log levels for O(1) lookup.
var validLogLevels = map[string]struct{}{
	"trace": {},
	"debug": {},
	"info":  {},
	"warn":  {},
	"error": {},
}

// validTransports is the canonical set of root-level --transport values
// shared by every CLI binary in the stack (qrdb / xkmsctl /
// quicbaasctl / platformctl). O(1) lookup; the values match the keys
// of transportBuilders in config.go plus the "embedded" sentinel which
// requires the desktop/GUI build.
var validTransports = map[string]struct{}{
	transportREST:     {},
	transportGRPC:     {},
	transportQUIC:     {},
	transportMCP:      {},
	transportUnix:     {},
	transportEmbedded: {},
}

// schemePrefixes lists the URL prefixes that, when present on --server,
// override the default --transport value. This lets operators say
// `--server https://host` without having to also supply
// `--transport rest`. Listed longest-first to ensure correct prefix
// matching by the resolver.
var schemePrefixes = []string{
	"https://",
	"grpcs://",
	"quics://",
	"unix://",
	"http://",
	"grpc://",
	"quic://",
	"mcp://",
}

// Package-level state shared across all subcommands. These are set
// during PersistentPreRunE from resolved flags.
var (
	client       *sdk.Client
	baseClient   *sdk.Client // the connected client client is scoped from; closeCLIClient closes both
	outputFormat string
	logLevel     string
	logFile      string
)

// newRootCmd creates the root cobra.Command for the qrdb client CLI.
// It registers global flags and all subcommands.
//
// The canonical persistent flag set documented here is the gold-standard
// surface mirrored by xkmsctl, quicbaasctl, and platformctl. In
// particular:
//
//   - --transport defaults to "unix" (most secure local).
//   - Supported values: rest | grpc | quic | mcp | unix | embedded.
//   - A scheme on --server (e.g. https://, grpcs://, mcp://) overrides
//     the --transport default so URL-style addresses "just work" without
//     forcing operators to also pass --transport.
//   - --output is the persistent output-format flag honored by every
//     read-only subcommand.
func newRootCmd() *cobra.Command {
	var (
		serverFlag    string
		transportFlag string
		caFile        string
		certFile      string
		keyFile       string
		tlsServerName string
		timeout       time.Duration
		databaseFlag  string
	)

	rootCmd := &cobra.Command{
		Use:   "qrdb",
		Short: "QRDB client -- interact with a qrdbd server",
		Long: `QRDB client CLI.

The client talks to a qrdbd server over one of six transports. Operators
select the transport with --transport (default: unix). A URL scheme on
--server overrides the default so https://, grpcs://, mcp://, unix://
addresses work without an explicit --transport.

Supported transports:
  rest      HTTP/JSON REST API (default port 63002)
  grpc      gRPC (default port 63003)
  quic      QUIC (default port 63004)
  mcp       Model Context Protocol over HTTPS
  unix      Unix domain socket (default: /var/run/qrdbd/qrdbd.sock) [DEFAULT]
  embedded  In-process server (desktop/GUI build only)`,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			// Skip client construction for commands that do not need a
			// server connection: version/help, cobra's built-in
			// completion script generator (and its per-shell children),
			// and "enroll" -- the redeemer holds no credential yet, so it
			// builds its own unauthenticated transport (newInvitationClient)
			// rather than the ordinary connected client.
			if cmd.Name() == "version" || cmd.Name() == "help" || cmd.Name() == "enroll" || isRegisterCmd(cmd) || isCompletionCmd(cmd) {
				return nil
			}

			// Validate output format.
			format, _ := cmd.Root().PersistentFlags().GetString("output")
			if err := validateOutputFormat(format); err != nil {
				return err
			}
			outputFormat = format

			// A command that works on local files alone -- placement
			// prepare, run on an offline signing workstation -- needs no
			// server: it is given the output format and nothing is
			// connected.
			if isOfflineCmd(cmd) {
				return nil
			}

			// Validate transport name against the canonical set.
			if err := validateTransport(transportFlag); err != nil {
				return err
			}

			// Apply the "scheme overrides default --transport" rule:
			// when --transport is still at its default value AND
			// --server carries a recognized URL scheme, clear the
			// transport so resolveTransport auto-detects from the
			// scheme. An explicitly-supplied --transport always wins.
			effectiveTransport := transportFlag
			if !cmd.Root().PersistentFlags().Changed("transport") &&
				serverHasScheme(serverFlag) {
				effectiveTransport = ""
			}

			transportType, address := resolveTransport(serverFlag, effectiveTransport)

			// Build and connect the SDK client.
			c, err := buildClient(cmd.Context(), transportType, address, caFile, certFile, keyFile, tlsServerName, timeout)
			if err != nil {
				return err
			}

			baseClient = c

			// Scope data-plane operations to a named database when
			// requested, mirroring the GUI's per-database workspace.
			if databaseFlag != "" {
				c, err = scopeClientToDatabase(c, databaseFlag, transportType)
				if err != nil {
					return err
				}
			}
			client = c
			clientTransport = transportType

			return nil
		},
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	// Global persistent flags.
	pflags := rootCmd.PersistentFlags()
	pflags.StringVar(&serverFlag, "server", "",
		"Server address (default: auto-detect; a URL scheme overrides --transport)")
	pflags.StringVar(&transportFlag, "transport", transportUnix,
		"Transport type: rest | grpc | quic | mcp | unix | embedded")
	pflags.StringVar(&caFile, "ca-file", "", "TLS CA certificate file")
	pflags.StringVar(&certFile, "cert-file", "", "TLS client certificate file")
	pflags.StringVar(&keyFile, "key-file", "", "TLS client key file")
	pflags.StringVar(&tlsServerName, "tls-server-name", "",
		"Full host name to send as the TLS server name (SNI) and to check the server certificate against (default: the host of --server; needs --ca-file)")
	pflags.StringVar(&outputFormat, "output", "table", "Output format: table | json | yaml")
	pflags.DurationVar(&timeout, "timeout", 10*time.Second, "Request timeout")
	pflags.StringVar(&logLevel, "log-level", "info", "Log level: trace | debug | info | warn | error")
	pflags.StringVar(&logFile, "log-file", "", "Log file path (default: stdout)")
	pflags.StringVar(&databaseFlag, "database", "",
		"Database to scope data-plane commands to (default: the server's default database)")

	// Subcommand groups.
	kvCmd := newKVCmd()
	rootCmd.AddCommand(kvCmd)
	rootCmd.AddCommand(newAdminCmd())
	rootCmd.AddCommand(newClusterCmd())
	rootCmd.AddCommand(newTxCmd())
	rootCmd.AddCommand(newBatchCmd())
	rootCmd.AddCommand(newWatchCmd())
	rootCmd.AddCommand(newLeaseCmd())
	rootCmd.AddCommand(newLockCmd())
	rootCmd.AddCommand(newSQLiteCmd())
	if cmd := newTSCmd(); cmd != nil {
		rootCmd.AddCommand(cmd)
	}
	if cmd := newVectorCmd(); cmd != nil {
		rootCmd.AddCommand(cmd)
	}
	if cmd := newVlogCmd(); cmd != nil {
		rootCmd.AddCommand(cmd)
	}
	rootCmd.AddCommand(newIndexCmd())
	rootCmd.AddCommand(newDatabaseCmd())
	rootCmd.AddCommand(newCollectionCmd())
	if cmd := newSQLCmd(); cmd != nil {
		rootCmd.AddCommand(cmd)
	}
	rootCmd.AddCommand(newAuditCmd())
	rootCmd.AddCommand(newUsersCmd())
	rootCmd.AddCommand(newRolesCmd())
	rootCmd.AddCommand(newGroupsCmd())

	// The tenant command tree is assembled here (rather than inside
	// newTenantCmd itself) so the tenant-scoped share-holder surface
	// (barrier_holders.go's newTenantBarrierHolderCmds) can be grafted on
	// without editing tenant.go.
	tenantCmd := newTenantCmd()
	tenantCmd.AddCommand(newTenantBarrierHolderCmds()...)
	rootCmd.AddCommand(tenantCmd)

	rootCmd.AddCommand(newInitCmd())
	rootCmd.AddCommand(newEnrollCmd())
	rootCmd.AddCommand(newRegisterCmd())
	rootCmd.AddCommand(newAuthCmd())
	rootCmd.AddCommand(newBootstrapCmd())
	rootCmd.AddCommand(newCACmd())
	rootCmd.AddCommand(newCredentialCmd())
	rootCmd.AddCommand(newDEKCmd())
	rootCmd.AddCommand(newABACCmd())
	rootCmd.AddCommand(newBarrierCmd())
	rootCmd.AddCommand(newClusterIsolationPolicyCmd())
	rootCmd.AddCommand(newCeremonyCmd())
	rootCmd.AddCommand(newBackupCmd())
	rootCmd.AddCommand(newRebalanceCmd())
	rootCmd.AddCommand(newVolumePoolCmd())
	rootCmd.AddCommand(newEmbeddingCmd())
	if cmd := newRAGCmd(); cmd != nil {
		rootCmd.AddCommand(cmd)
	}
	rootCmd.AddCommand(newVersionCmd())

	// Top-level aliases for common KV operations.
	rootCmd.AddCommand(newPutAliasCmd(kvCmd))
	rootCmd.AddCommand(newGetAliasCmd(kvCmd))
	rootCmd.AddCommand(newDelAliasCmd(kvCmd))

	return rootCmd
}

// closeCLIClient closes the client the root command connected once the
// command has run. Without it the process exits with its QUIC connection
// still open: the server gets no CONNECTION_CLOSE and holds the connection,
// and its per-peer slot, until the idle timeout, so a script that runs the
// CLI in a loop (following a move with get-move) runs out of connections.
func closeCLIClient() {
	if client != nil && client != baseClient {
		_ = client.Close()
	}
	if baseClient != nil {
		_ = baseClient.Close()
	}
	client, baseClient = nil, nil
}

// validOutputFormats is the set of supported output formats for O(1) lookup.
var validOutputFormats = map[string]struct{}{
	"table": {},
	"json":  {},
	"yaml":  {},
}

// validateOutputFormat checks whether the given format is supported.
func validateOutputFormat(format string) error {
	if _, ok := validOutputFormats[format]; !ok {
		return &OutputFormatError{Format: format}
	}
	return nil
}

// validateTransport checks that the supplied --transport value names
// one of the canonical transports. An empty value is accepted as
// "auto" (preserved for backward compatibility with tooling that
// already explicitly clears the flag); the resolver then falls back to
// the auto-detect path.
func validateTransport(name string) error {
	if name == "" {
		return nil
	}
	if _, ok := validTransports[name]; !ok {
		return &InvalidArgError{
			Arg:    "--transport",
			Reason: "must be one of rest, grpc, quic, mcp, unix, embedded",
		}
	}
	return nil
}

// serverHasScheme reports whether the --server value carries a URL
// scheme that the resolver should honor over the default --transport.
func serverHasScheme(server string) bool {
	for _, p := range schemePrefixes {
		if strings.HasPrefix(server, p) {
			return true
		}
	}
	return false
}

// newPutAliasCmd creates a top-level "put" command that delegates to "kv put".
func newPutAliasCmd(kvCmd *cobra.Command) *cobra.Command {
	for _, sub := range kvCmd.Commands() {
		if sub.Name() == "put" {
			alias := *sub
			alias.Use = "put <key> <value>"
			alias.Aliases = nil
			return &alias
		}
	}
	return nil
}

// newGetAliasCmd creates a top-level "get" command that delegates to "kv get".
func newGetAliasCmd(kvCmd *cobra.Command) *cobra.Command {
	for _, sub := range kvCmd.Commands() {
		if sub.Name() == "get" {
			alias := *sub
			alias.Use = "get <key>"
			alias.Aliases = nil
			return &alias
		}
	}
	return nil
}

// newDelAliasCmd creates a top-level "del" command that delegates to "kv del".
func newDelAliasCmd(kvCmd *cobra.Command) *cobra.Command {
	for _, sub := range kvCmd.Commands() {
		if sub.Name() == "del" {
			alias := *sub
			alias.Use = "del <key>"
			alias.Aliases = nil
			return &alias
		}
	}
	return nil
}
