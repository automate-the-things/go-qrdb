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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/analysis"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/importguard"
)

func TestMain_RunsTheImportGuard(t *testing.T) {
	original := checker
	t.Cleanup(func() { checker = original })
	var ran []*analysis.Analyzer
	checker = func(a *analysis.Analyzer) { ran = append(ran, a) }
	main()
	require.Len(t, ran, 1)
	require.Same(t, importguard.Analyzer, ran[0])
}

// TestCommand runs the built command as a plugin's CI does, over a module whose
// go-qrdb is a stub.
func TestCommand(t *testing.T) {
	tool := filepath.Join(t.TempDir(), "pluginimports")
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", tool, ".").CombinedOutput()
	require.NoError(t, err, string(out))

	const node = "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	dir := t.TempDir()
	write := func(name, content string) {
		path := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
	write("go.mod", `module example.com/invoices

go 1.25

require github.com/jeremyhahn/go-qrdb/sdk/go v0.0.0

replace github.com/jeremyhahn/go-qrdb/sdk/go => ./sdk
`)
	write("sdk/go.mod", "module github.com/jeremyhahn/go-qrdb/sdk/go\n\ngo 1.25\n")
	write("sdk/plugin/plugin.go", "package plugin\n")
	write("sdk/node/node.go", "package node\n")
	write("invoices.go", "package invoices\n\nimport _ \"github.com/jeremyhahn/go-qrdb/sdk/go/plugin\"\n")

	guard := func(goflags string) (string, error) {
		cmd := exec.CommandContext(t.Context(), tool, "./...")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GOFLAGS="+goflags, "GOWORK=off", "GOPROXY=off")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	text, err := guard("")
	require.NoError(t, err, text)

	// A package that exists only under the plugin's tag is seen with the tag.
	write("tagged/tagged.go", "//go:build plugin_invoices\n\npackage tagged\n\nimport _ \""+node+"\"\n")
	text, err = guard("-tags=plugin_invoices")
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, text)
	require.Contains(t, text, "tagged.go:5:10: a plugin may not import "+node)
}
