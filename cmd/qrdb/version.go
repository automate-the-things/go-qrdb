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
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
)

// devVersion is the version of a binary that names no release.
const devVersion = "dev"

// cliModulePath is the main module of a CLI built from this repository.
const cliModulePath = "github.com/jeremyhahn/go-qrdb"

// readCLIBuildInfo is debug.ReadBuildInfo, replaced by tests.
var readCLIBuildInfo = debug.ReadBuildInfo

// buildVersion returns the version this binary was built as: main.version's
// link stamp, else the release the Go build info names (a binary installed
// with go install at a version), else "dev".
func buildVersion() string {
	if version != devVersion {
		return version
	}
	bi, ok := readCLIBuildInfo()
	if !ok || bi == nil || bi.Main.Path != cliModulePath {
		return devVersion
	}
	if v, ok := releaseOf(bi.Main.Version); ok {
		return v
	}
	return devVersion
}

// releaseOf returns the release a module version names, without its leading
// "v". An empty or (devel) version, a pseudo-version (an untagged commit), a
// +dirty build (a modified checkout) and an unparsable version name no
// release. These are the rules qrdbd applies in pkg/release, which the CLI
// may not import.
func releaseOf(v string) (string, bool) {
	if module.IsPseudoVersion(v) || strings.HasSuffix(v, "+dirty") {
		return "", false
	}
	// IsValid also accepts the short forms v1 and v1.2, which Canonical
	// completes; a release is written in full.
	if !semver.IsValid(v) || semver.Canonical(v)+semver.Build(v) != v {
		return "", false
	}
	return strings.TrimPrefix(v, "v"), true
}

// newVersionCmd creates the version command that displays build information.
func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		RunE: func(_ *cobra.Command, _ []string) error {
			_, _ = fmt.Fprintf(outputWriter, "QRDB CLI v%s\n", buildVersion())
			_, _ = fmt.Fprintf(outputWriter, "  commit: %s\n", gitCommit)
			_, _ = fmt.Fprintf(outputWriter, "  built:  %s\n", buildDate)
			return nil
		},
	}
}
