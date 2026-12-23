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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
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

// With no link stamp the version is pkg/release's, which reads the Go build
// info (#2930).
func TestVersion_UnstampedUsesRelease(t *testing.T) {
	setVersionStamp(t, "dev")
	t.Cleanup(releasetest.Set("9.8.7-alpha"))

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
	t.Cleanup(releasetest.Set("9.8.7-alpha"))

	out, bound := runVersion(t)
	if !strings.Contains(out, "QRDB CLI v1.2.3\n") || bound != "1.2.3" {
		t.Errorf("printed %q, binding %q; want the stamp 1.2.3", out, bound)
	}
}
