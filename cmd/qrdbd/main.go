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

// Package main implements qrdbd, the QuicRaft DB server daemon for
// running distributed key-value store nodes backed by Raft consensus.
package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// gitCommit and buildDate are set at build time via ldflags; the release
// version is pkg/release's, which the node also announces to its peers:
//
//	go build -ldflags "-X github.com/jeremyhahn/go-qrdb/pkg/release.version=... -X main.gitCommit=... -X main.buildDate=..."
var (
	gitCommit = "unknown"
	buildDate = "unknown"
)

// main is the entry point for the qrdbd daemon. It holds nothing but the
// os.Exit call so that every deferred cleanup along the way — including
// runStart's mlocked-memory wipe on the `start` path — actually runs before
// the process leaves.
func main() {
	os.Exit(run())
}

// run is the daemon body and returns the process exit code. It is intentionally
// excluded from unit test coverage: integration tests exercise the full command
// surface via cobra subcommands instead.
//
// The process-wide locked-memory budget (secure.SetAllocator) and its
// matching secure.WipeAll on the way out belong to `start` alone (see
// runStart) — that is the one subcommand that allocates protected memory at
// all. `status`, `peers` and `version` are read-only client queries against a
// running node with no secret material of their own; requiring them to
// satisfy an mlock budget, or to hold RLIMIT_MEMLOCK headroom they never use,
// would refuse a plain `qrdbd version` on a host sized only for what `start`
// needs (go-qrdb#114 review).
func run() int {
	// cobra prints the error on stderr itself; printing it here would show it
	// twice.
	if err := newRootCmd().Execute(); err != nil {
		return 1
	}
	return 0
}

// newRootCmd builds the qrdbd command tree. The root leaves SilenceUsage
// unset, so a flag error on any subcommand prints that subcommand's usage;
// start silences usage itself once its flags parsed (#1914).
func newRootCmd() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:   "qrdbd",
		Short: "QuicRaft DB -- distributed key-value store daemon",
		Long:  "QuicRaft DB daemon is a high-performance distributed key-value store powered by multi-group Raft consensus with QUIC transport.",
	}

	rootCmd.AddCommand(newStartCmd())
	rootCmd.AddCommand(newStatusCmd())
	rootCmd.AddCommand(newPeersCmd())
	rootCmd.AddCommand(newNodeIdentityCmd())
	rootCmd.AddCommand(newVersionCmd())
	return rootCmd
}

// buildTags is release.BuildTags, replaced by tests.
var buildTags = release.BuildTags

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Printf("QuicRaft DB v%s\n", release.Version())
			fmt.Printf("  commit: %s\n", gitCommit)
			fmt.Printf("  built:  %s\n", buildDate)
			tags := strings.Join(buildTags(), " ")
			if tags == "" {
				tags = "none"
			}
			fmt.Printf("  tags:   %s\n", tags)
		},
	}
}
