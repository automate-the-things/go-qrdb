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

package lock

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const goodMod = `module example.com/distribution

go 1.25

require (
	example.com/alpha v1.2.3
	example.com/beta/v2 v2.0.0-rc.1
)

require example.com/library v0.1.0 // indirect
`

const goodSum = "example.com/alpha v1.2.3 " + digestA + "\n" +
	"example.com/alpha v1.2.3/go.mod " + digestB + "\n" +
	"example.com/beta/v2 v2.0.0-rc.1 " + digestB + "\n" +
	"\n" +
	"example.com/library v0.1.0/go.mod " + digestA + "\n"

func twoPlugins() *Lock {
	return &Lock{APIVersion: APIVersion, Plugins: []Entry{alpha(), beta()}}
}

func noPlugin(Source) (bool, error) { return false, nil }

func TestCheck_ModulesMatch(t *testing.T) {
	var asked []Source
	err := twoPlugins().Check(ModuleFiles{GoMod: []byte(goodMod), GoSum: []byte(goodSum), IsPlugin: func(s Source) (bool, error) {
		asked = append(asked, s)
		return false, nil
	}})
	require.NoError(t, err)
	require.Equal(t, []Source{{Path: "example.com/library", Version: "v0.1.0"}}, asked)
}

func TestCheck_LockedPluginDiffers(t *testing.T) {
	for name, tc := range map[string]struct {
		mod, sum string
		want     error
	}{
		"not required":     {strings.Replace(goodMod, "\texample.com/alpha v1.2.3\n", "", 1), goodSum, ErrNotRequired},
		"other version":    {strings.Replace(goodMod, "alpha v1.2.3", "alpha v1.2.4", 1), goodSum, ErrVersionMismatch},
		"other digest":     {goodMod, strings.Replace(goodSum, "alpha v1.2.3 "+digestA, "alpha v1.2.3 "+digestB, 1), ErrDigestMismatch},
		"only go.mod sum":  {goodMod, strings.Replace(goodSum, "example.com/alpha v1.2.3 "+digestA+"\n", "", 1), ErrDigestMismatch},
		"empty go.sum":     {goodMod, "", ErrDigestMismatch},
		"replaced by path": {goodMod + "\nreplace example.com/alpha => ../alpha\n", goodSum, ErrReplaced},
		"replaced by fork": {goodMod + "\nreplace example.com/alpha v1.2.3 => example.com/fork v1.2.3\n", goodSum, ErrReplaced},
	} {
		t.Run(name, func(t *testing.T) {
			err := twoPlugins().Check(ModuleFiles{GoMod: []byte(tc.mod), GoSum: []byte(tc.sum), IsPlugin: noPlugin})
			require.ErrorIs(t, err, tc.want)
			var pe *PluginError
			require.ErrorAs(t, err, &pe)
			require.Equal(t, alpha().ID, pe.ID)
			require.ErrorContains(t, err, alpha().ID)
		})
	}
}

func TestCheck_ReportsEveryPlugin(t *testing.T) {
	err := twoPlugins().Check(ModuleFiles{GoMod: []byte("module m\n\ngo 1.25\n"), IsPlugin: noPlugin})
	require.ErrorContains(t, err, alpha().ID)
	require.ErrorContains(t, err, beta().ID)
}

func TestCheck_ReplaceOfAnotherVersionIsIgnored(t *testing.T) {
	mod := goodMod + "\nreplace example.com/alpha v1.0.0 => ../alpha\n"
	require.NoError(t, twoPlugins().Check(ModuleFiles{GoMod: []byte(mod), GoSum: []byte(goodSum), IsPlugin: noPlugin}))
}

func TestCheck_ExtraPlugin(t *testing.T) {
	for name, tc := range map[string]struct {
		replace string
		source  Source
	}{
		"module":               {"", Source{Path: "example.com/library", Version: "v0.1.0"}},
		"directory":            {"replace example.com/library => ../library\n", Source{Path: "../library"}},
		"version replace wins": {"replace (\n\texample.com/library v0.1.0 => example.com/fork v0.2.0\n\texample.com/library => ../library\n)\n", Source{Path: "example.com/fork", Version: "v0.2.0"}},
	} {
		t.Run(name, func(t *testing.T) {
			err := twoPlugins().Check(ModuleFiles{
				GoMod:    []byte(goodMod + "\n" + tc.replace),
				GoSum:    []byte(goodSum),
				IsPlugin: func(s Source) (bool, error) { return s == tc.source, nil },
			})
			require.ErrorIs(t, err, ErrNotLocked)
			var pe *PluginError
			require.ErrorAs(t, err, &pe)
			require.Equal(t, "example.com/library", pe.Repository)
			require.Empty(t, pe.ID)
			require.ErrorContains(t, err, "example.com/library")
		})
	}
}

func TestCheck_Refusals(t *testing.T) {
	errLookup := errors.New("no network")
	good := ModuleFiles{GoMod: []byte(goodMod), GoSum: []byte(goodSum), IsPlugin: noPlugin}
	for name, tc := range map[string]struct {
		edit func(*Lock, *ModuleFiles)
		want error
	}{
		"invalid lock":     {func(l *Lock, _ *ModuleFiles) { l.APIVersion = "" }, ErrInvalid},
		"no IsPlugin":      {func(_ *Lock, f *ModuleFiles) { f.IsPlugin = nil }, ErrModuleFiles},
		"malformed go.mod": {func(_ *Lock, f *ModuleFiles) { f.GoMod = []byte("require (") }, ErrModuleFiles},
		"no go directive":  {func(_ *Lock, f *ModuleFiles) { f.GoMod = []byte(strings.Replace(goodMod, "go 1.25\n", "", 1)) }, ErrModuleFiles},
		"go before 1.17":   {func(_ *Lock, f *ModuleFiles) { f.GoMod = []byte(strings.Replace(goodMod, "go 1.25", "go 1.16", 1)) }, ErrModuleFiles},
		"malformed go.sum": {func(_ *Lock, f *ModuleFiles) { f.GoSum = []byte("example.com/alpha v1.2.3\n") }, ErrModuleFiles},
		"two go.sum hashes": {func(_ *Lock, f *ModuleFiles) {
			f.GoSum = []byte(goodSum + "example.com/alpha v1.2.3 " + digestB + "\n")
		}, ErrModuleFiles},
		"go.sum line too long": {func(_ *Lock, f *ModuleFiles) {
			f.GoSum = []byte(strings.Repeat("x", 1<<17))
		}, ErrModuleFiles},
		"lookup fails": {func(_ *Lock, f *ModuleFiles) {
			f.IsPlugin = func(Source) (bool, error) { return false, errLookup }
		}, errLookup},
	} {
		t.Run(name, func(t *testing.T) {
			l, files := twoPlugins(), good
			tc.edit(l, &files)
			require.ErrorIs(t, l.Check(files), tc.want)
		})
	}
}

func TestSource_Dir(t *testing.T) {
	_, local := Source{Path: "example.com/alpha", Version: "v1.2.3"}.Dir("/dist")
	require.False(t, local)

	dir, local := Source{Path: "../alpha"}.Dir("/work/dist")
	require.True(t, local)
	require.Equal(t, filepath.FromSlash("/work/alpha"), dir)

	abs := t.TempDir()
	dir, local = Source{Path: abs}.Dir("/work/dist")
	require.True(t, local)
	require.Equal(t, abs, dir)
}
