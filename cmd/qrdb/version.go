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

	"github.com/spf13/cobra"
)

// newVersionCmd creates the version command that displays build information.
func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, _ = fmt.Fprintf(outputWriter, "QRDB CLI v%s\n", version)
			_, _ = fmt.Fprintf(outputWriter, "  commit: %s\n", gitCommit)
			_, _ = fmt.Fprintf(outputWriter, "  built:  %s\n", buildDate)
			return nil
		},
	}
}
