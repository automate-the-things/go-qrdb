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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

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
