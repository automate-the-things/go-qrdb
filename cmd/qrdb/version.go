// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// buildVersion returns the version this binary was built as: main.version's
// link stamp, else release.Version, which falls back to the Go build info
// (a binary installed with go install at a version).
func buildVersion() string {
	if version != release.Dev {
		return version
	}
	return release.Version()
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
