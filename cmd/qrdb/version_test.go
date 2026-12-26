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
	"bytes"
	"runtime/debug"
	"strings"
	"testing"
)

// runVersion returns what `qrdb version` prints and the version the desktop
// binding reports.
func runVersion(t *testing.T) (string, string) {
	t.Helper()
	saved := outputWriter
	t.Cleanup(func() { outputWriter = saved })
	var buf bytes.Buffer
	outputWriter = &buf
	cmd := newVersionCmd()
	cmd.SetArgs([]string{})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	return buf.String(), NewConnectionBinding(testLogger(t)).GetVersion()["version"]
}

// setVersionStamp stands in for the main.version link flag.
func setVersionStamp(t *testing.T, v string) {
	t.Helper()
	saved := version
	t.Cleanup(func() { version = saved })
	version = v
}

// setBuildInfo stands in for the Go build info of a binary whose main module
// is path at version v.
func setBuildInfo(t *testing.T, path, v string) {
	t.Helper()
	setBuildInfoReader(t, func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{Main: debug.Module{Path: path, Version: v}}, true
	})
}

func setBuildInfoReader(t *testing.T, read func() (*debug.BuildInfo, bool)) {
	t.Helper()
	saved := readCLIBuildInfo
	t.Cleanup(func() { readCLIBuildInfo = saved })
	readCLIBuildInfo = read
}

// With no link stamp the version is the main module's, from the Go build
// info (#2930).
func TestVersion_UnstampedUsesBuildInfo(t *testing.T) {
	setVersionStamp(t, "dev")
	setBuildInfo(t, cliModulePath, "v9.8.7-alpha")

	out, bound := runVersion(t)
	if !strings.Contains(out, "QRDB CLI v9.8.7-alpha\n") {
		t.Errorf("qrdb version printed %q, want v9.8.7-alpha", out)
	}
	if bound != "9.8.7-alpha" {
		t.Errorf("GetVersion version = %q, want 9.8.7-alpha", bound)
	}
}

// The link stamp wins over the build info.
func TestVersion_StampWins(t *testing.T) {
	setVersionStamp(t, "1.2.3")
	setBuildInfo(t, cliModulePath, "v9.8.7-alpha")

	out, bound := runVersion(t)
	if !strings.Contains(out, "QRDB CLI v1.2.3\n") || bound != "1.2.3" {
		t.Errorf("printed %q, binding %q; want the stamp 1.2.3", out, bound)
	}
}

func TestBuildVersion_BuildInfo(t *testing.T) {
	setVersionStamp(t, "dev")
	for _, tc := range []struct {
		name, path, version, want string
	}{
		{"release", cliModulePath, "v1.2.3", "1.2.3"},
		{"build metadata", cliModulePath, "v1.2.3-rc.1+build.5", "1.2.3-rc.1+build.5"},
		{"empty", cliModulePath, "", "dev"},
		{"devel", cliModulePath, "(devel)", "dev"},
		{"pseudo-version", cliModulePath, "v0.59.2-0.20261224010203-d06fa62a2912", "dev"},
		{"dirty release", cliModulePath, "v1.2.3+dirty", "dev"},
		{"dirty pseudo-version", cliModulePath, "v0.59.2-0.20261224010203-d06fa62a2912+dirty", "dev"},
		{"short version", cliModulePath, "v1.2", "dev"},
		{"leading zero", cliModulePath, "v1.02.3", "dev"},
		{"unparsable", cliModulePath, "vnext", "dev"},
		{"another main module", "example.com/app", "v1.2.3", "dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setBuildInfo(t, tc.path, tc.version)
			if got := buildVersion(); got != tc.want {
				t.Errorf("buildVersion() = %q for %s@%s, want %q", got, tc.path, tc.version, tc.want)
			}
		})
	}
}

func TestBuildVersion_NoBuildInfo(t *testing.T) {
	setVersionStamp(t, "dev")
	setBuildInfoReader(t, func() (*debug.BuildInfo, bool) { return nil, false })
	if got := buildVersion(); got != "dev" {
		t.Errorf("buildVersion() = %q with no build info, want dev", got)
	}
}
