//go:build integration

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

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const (
	// releasedModuleDir is the module that pins the released qrdbd: its
	// go.mod names the release and its go.sum holds the checksums. It is a
	// module of its own, so the release's dependencies stay out of this
	// tree's, and the integration image downloads it with the others.
	releasedModuleDir = "testdata/released"
	// releasedModulePath and releasedDaemonPackage are the module the
	// release is and the daemon in it.
	releasedModulePath    = "github.com/jeremyhahn/go-qrdb"
	releasedDaemonPackage = "github.com/jeremyhahn/go-qrdb/cmd/qrdbd"
)

// releasedVersion returns the release releasedModuleDir's go.mod pins, as
// go.mod writes it (v0.58.5-alpha).
func releasedVersion(t *testing.T) string {
	t.Helper()
	return pinnedRelease(t, releasedModuleDir)
}

// pinnedRelease returns the go-qrdb release the go.mod of the module in dir
// pins, as go.mod writes it.
func pinnedRelease(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "go.mod")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the released qrdbd's pin: %v", err)
	}
	mod, err := modfile.Parse(path, data, nil)
	if err != nil {
		t.Fatalf("parse the released qrdbd's pin: %v", err)
	}
	for _, r := range mod.Require {
		if r.Mod.Path == releasedModulePath {
			return r.Mod.Version
		}
	}
	t.Fatalf("%s requires no %s: it names no release to run", path, releasedModulePath)
	return ""
}

// buildReleasedBinary builds the qrdbd of the release releasedModuleDir pins,
// from that release's own source and dependencies, and returns its path. The
// source is the module the Go module proxy serves for the tag, so neither the
// tag nor its commit has to be in the clone. A build that cannot be made
// fails the test: a skip would report the released pair as proven.
func buildReleasedBinary(t *testing.T) string {
	t.Helper()
	version := releasedVersion(t)
	root, err := filepath.Abs(releasedModuleDir)
	if err != nil {
		t.Fatalf("resolve %s: %v", releasedModuleDir, err)
	}
	bin, err := qrdbdharness.BuildBinary(releasedDaemonPackage,
		qrdbdharness.WithRepoRoot(root),
		qrdbdharness.WithBinaryName("qrdbd-released"),
		qrdbdharness.WithReleaseVersion(strings.TrimPrefix(version, "v")))
	if err != nil {
		t.Fatalf("cannot obtain qrdbd %s, the release test/integration/%s/go.mod pins: %v\n"+
			"Its modules come from the module cache or GOPROXY; where GOPROXY is off, run `go mod download` in that directory first.",
			version, releasedModuleDir, err)
	}
	return bin
}
