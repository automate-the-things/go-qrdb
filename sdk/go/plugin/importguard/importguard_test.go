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

package importguard

import (
	"go/token"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestAnalyzer_ContractOnlyPasses(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer, "good")
}

func TestAnalyzer_RefusesOtherImports(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer, "bad")
}

// noWants lets a test read diagnostics where analysistest reads no want
// comments: in a file the build tags leave out.
type noWants struct{}

func (noWants) Errorf(string, ...any) {}

func TestAnalyzer_RefusesInFileLeftOutByTags(t *testing.T) {
	results := analysistest.Run(noWants{}, analysistest.TestData(), Analyzer, "tagged")
	require.Len(t, results, 1)
	require.NoError(t, results[0].Err)
	require.Len(t, results[0].Diagnostics, 1)
	require.Contains(t, results[0].Diagnostics[0].Message, "a plugin may not import "+module+"/pkg/server: ")
}

func TestAllowed(t *testing.T) {
	for path, want := range map[string]bool{
		"context":                             true,
		module + "-kit":                       true,
		sdk:                                   true,
		module:                                false,
		module + "/v2":                        false,
		sdk + "/lock":                         false,
		sdk + "test":                          false,
		module + "/sdk/go/proto/plugin/v1":    true,
		module + "/pkg/api/grpc/proto/qrdbv1": true,
		module + "/pkg/api/grpc":              false,
		module + "/sdk/go/protox":             false,
		module + "/sdk/go/node":               false,
		module + "/pkg/server":                false,
	} {
		require.Equal(t, want, allowed(path), path)
	}
}

// TestRun_UnreadableIgnoredFile: a file the guard cannot check is an error, not
// a pass.
func TestRun_UnreadableIgnoredFile(t *testing.T) {
	broken := filepath.Join(t.TempDir(), "broken.go")
	require.NoError(t, os.WriteFile(broken, []byte("import"), 0o600))

	_, err := run(&analysis.Pass{IgnoredFiles: []string{"gone.go"}, ReadFile: os.ReadFile})
	require.ErrorIs(t, err, os.ErrNotExist)

	pass := &analysis.Pass{Fset: token.NewFileSet(), IgnoredFiles: []string{broken}, ReadFile: os.ReadFile}
	_, err = run(pass)
	require.ErrorContains(t, err, "broken.go")

	pass.IgnoredFiles = []string{"_draft.go", ".#lock.go", "asm.s"}
	_, err = run(pass)
	require.NoError(t, err)
}
