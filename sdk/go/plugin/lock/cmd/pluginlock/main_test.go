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
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/mod/module"
	"golang.org/x/mod/sumdb/dirhash"
	"golang.org/x/mod/zip"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/lock"
)

// references holds the reference plugin and distribution (test/plugin).
const references = "../../../../../../test/plugin/testdata/reference"

const (
	pluginPath = "example.com/qrdb/reference-plugin"
	extraPath  = "example.com/qrdb/extra-plugin"
)

// The test binary stands in for another program when one of these is set.
const (
	asCommandEnv  = "PLUGINLOCK_TEST_AS_COMMAND"
	goDownloadEnv = "PLUGINLOCK_TEST_GO_DOWNLOAD"
)

func TestMain(m *testing.M) {
	if out, ok := os.LookupEnv(goDownloadEnv); ok && strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe") == "go" {
		fmt.Print(out)
		os.Exit(0)
	}
	if os.Getenv(asCommandEnv) != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// stubGo makes the go command one that succeeds and prints out.
func stubGo(t *testing.T, out string) {
	t.Helper()
	self, err := os.Executable()
	require.NoError(t, err)
	bin := t.TempDir()
	require.NoError(t, os.Symlink(self, filepath.Join(bin, "go")))
	t.Setenv("PATH", bin)
	t.Setenv(goDownloadEnv, out)
}

// requireExtra adds the extra plugin module to the distribution's go.mod.
func requireExtra(t *testing.T, dir string) {
	t.Helper()
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire "+extraPath+" v0.3.0\n")
}

// publish packs the reference plugin under the module path and version into a
// file GOPROXY and returns its digest.
func publish(t *testing.T, proxy, path, version string) string {
	t.Helper()
	src := t.TempDir()
	require.NoError(t, os.CopyFS(src, os.DirFS(filepath.Join(references, "plugin"))))
	goMod := []byte("module " + path + "\n\ngo 1.25\n")
	require.NoError(t, os.WriteFile(filepath.Join(src, "go.mod"), goMod, 0o600))

	at := filepath.Join(proxy, filepath.FromSlash(path), "@v")
	require.NoError(t, os.MkdirAll(at, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(at, version+".mod"), goMod, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(at, version+".info"), []byte(`{"Version":"`+version+`"}`), 0o600))
	var buf bytes.Buffer
	require.NoError(t, zip.CreateFromDir(&buf, module.Version{Path: path, Version: version}, src))
	zipFile := filepath.Join(at, version+".zip")
	require.NoError(t, os.WriteFile(zipFile, buf.Bytes(), 0o600))
	digest, err := dirhash.HashZip(zipFile, dirhash.DefaultHash)
	require.NoError(t, err)
	return digest
}

// newDistribution copies the reference distribution to a directory of its own
// and points the go command at a proxy that serves only the test's modules.
func newDistribution(t *testing.T) (dir, proxy string) {
	t.Helper()
	proxy = t.TempDir()
	t.Setenv("GOPROXY", "file://"+filepath.ToSlash(proxy))
	t.Setenv("GONOPROXY", "none")
	t.Setenv("GOPRIVATE", "")
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GOMODCACHE", t.TempDir())
	t.Setenv("GOFLAGS", "-modcacherw")
	digest := publish(t, proxy, pluginPath, "v1.0.0")

	dir = t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(filepath.Join(references, "distribution"))))
	require.Contains(t, read(t, dir, lock.FileName), digest,
		"the reference plugin changed: write its digest in the distribution's plugins.lock and go.sum")
	return dir, proxy
}

func read(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	return string(data)
}

// edit replaces the one occurrence of old in a file of the distribution.
func edit(t *testing.T, dir, name, old, repl string) {
	t.Helper()
	data := read(t, dir, name)
	require.Equal(t, 1, strings.Count(data, old), "occurrences of %q in %s", old, name)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(strings.Replace(data, old, repl, 1)), 0o600))
}

func runCheck(t *testing.T, dir string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(t.Context(), []string{"check", "-dir", dir}, &out)
	return out.String(), err
}

func requireRefused(t *testing.T, dir string, want error, names string) {
	t.Helper()
	out, err := runCheck(t, dir)
	require.ErrorIs(t, err, want)
	require.ErrorContains(t, err, names)
	require.Empty(t, out)
}

func TestCheck_ReferenceDistributionMatches(t *testing.T) {
	dir, _ := newDistribution(t)
	mod, sum := read(t, dir, "go.mod"), read(t, dir, "go.sum")
	out, err := runCheck(t, dir)
	require.NoError(t, err)
	require.Equal(t, "plugins.lock: 1 plugin(s) match go.mod and go.sum\n", out)
	require.Equal(t, mod, read(t, dir, "go.mod"))
	require.Equal(t, sum, read(t, dir, "go.sum"))
}

func TestCheck_WrongDigestNamesPlugin(t *testing.T) {
	dir, _ := newDistribution(t)
	l, err := lock.Parse([]byte(read(t, dir, lock.FileName)))
	require.NoError(t, err)
	edit(t, dir, lock.FileName, l.Plugins[0].Digest, "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=")
	requireRefused(t, dir, lock.ErrDigestMismatch, "example.reference")
}

func TestCheck_WrongVersionNamesPlugin(t *testing.T) {
	dir, _ := newDistribution(t)
	edit(t, dir, "go.mod", "v1.0.0", "v1.0.1")
	requireRefused(t, dir, lock.ErrVersionMismatch, "example.reference")
}

func TestCheck_ReplacedPlugin(t *testing.T) {
	dir, _ := newDistribution(t)
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nreplace "+pluginPath+" => ../plugin\n")
	requireRefused(t, dir, lock.ErrReplaced, "example.reference")
}

func TestCheck_ExtraPluginModule(t *testing.T) {
	dir, proxy := newDistribution(t)
	publish(t, proxy, extraPath, "v0.3.0")
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire "+extraPath+" v0.3.0 // indirect\n")
	sum := read(t, dir, "go.sum")
	requireRefused(t, dir, lock.ErrNotLocked, extraPath)
	require.Equal(t, sum, read(t, dir, "go.sum"), "the check wrote to the distribution's go.sum")
}

func TestCheck_ReplacedLibrary(t *testing.T) {
	dir, _ := newDistribution(t)
	library := t.TempDir()
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire example.com/library v0.1.0\n\nreplace example.com/library => "+filepath.ToSlash(library)+"\n")
	_, err := runCheck(t, dir)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(filepath.Join(library, lock.ManifestName), nil, 0o600))
	requireRefused(t, dir, lock.ErrNotLocked, "example.com/library")

	require.NoError(t, os.RemoveAll(library))
	requireRefused(t, dir, os.ErrNotExist, "example.com/library")
}

func TestCheck_ModuleNotDownloadable(t *testing.T) {
	dir, _ := newDistribution(t)
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire example.com/missing v0.1.0\n")
	requireRefused(t, dir, lock.ErrModuleFiles, "example.com/missing")
}

func TestCheck_ModuleContentMissing(t *testing.T) {
	dir, proxy := newDistribution(t)
	publish(t, proxy, extraPath, "v0.3.0")
	require.NoError(t, os.Remove(filepath.Join(proxy, filepath.FromSlash(extraPath), "@v", "v0.3.0.zip")))
	requireExtra(t, dir)
	requireRefused(t, dir, lock.ErrModuleFiles, "download "+extraPath+"@v0.3.0: ")
}

func TestCheck_ModuleContentNotAsInGoSum(t *testing.T) {
	dir, proxy := newDistribution(t)
	publish(t, proxy, extraPath, "v0.3.0")
	requireExtra(t, dir)
	sum := read(t, dir, "go.sum") + extraPath + " v0.3.0 h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.sum"), []byte(sum), 0o600))
	requireRefused(t, dir, lock.ErrModuleFiles, "checksum mismatch")
}

func TestCheck_GoCommandOutput(t *testing.T) {
	for name, tc := range map[string]struct{ out, want string }{
		"module not reported": {`{"Path":"example.com/other","Version":"v1.0.0"}`, "go mod download did not report " + extraPath + "@v0.3.0"},
		"not JSON":            {"downloading", "read the output of go mod download"},
		"truncated":           {`{"Path":`, "read the output of go mod download"},
	} {
		t.Run(name, func(t *testing.T) {
			dir, _ := newDistribution(t)
			requireExtra(t, dir)
			stubGo(t, tc.out)
			requireRefused(t, dir, lock.ErrModuleFiles, tc.want)
		})
	}
}

func TestCheck_NoTemporaryDirectory(t *testing.T) {
	dir, _ := newDistribution(t)
	requireExtra(t, dir)
	absent := filepath.Join(t.TempDir(), "absent")
	t.Setenv("TMPDIR", absent)
	requireRefused(t, dir, lock.ErrModuleFiles, "make a directory for the module files")
}

// A path that cannot be examined must not read as an absent one.
func TestCheck_PathNotExaminable(t *testing.T) {
	loop := func(t *testing.T, path string) {
		t.Helper()
		require.NoError(t, os.Symlink(filepath.Base(path), path))
	}
	t.Run("vendor directory", func(t *testing.T) {
		dir, _ := newDistribution(t)
		loop(t, filepath.Join(dir, "vendor"))
		out, err := runCheck(t, dir)
		require.ErrorContains(t, err, "look for a vendor directory")
		require.Empty(t, out)
	})
	t.Run("manifest", func(t *testing.T) {
		dir, _ := newDistribution(t)
		library := t.TempDir()
		loop(t, filepath.Join(library, lock.ManifestName))
		edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire example.com/library v0.1.0\n\nreplace example.com/library => "+filepath.ToSlash(library)+"\n")
		requireRefused(t, dir, lock.ErrModuleFiles, "look for the manifest")
	})
}

func TestMain_PrintsResult(t *testing.T) {
	dir, _ := newDistribution(t)
	out, err := os.Create(filepath.Join(t.TempDir(), "out"))
	require.NoError(t, err)
	args, stdout := os.Args, os.Stdout
	t.Cleanup(func() { os.Args, os.Stdout = args, stdout })
	os.Args, os.Stdout = []string{"pluginlock", "check", "-dir", dir}, out
	main()
	require.NoError(t, out.Close())
	require.Equal(t, "plugins.lock: 1 plugin(s) match go.mod and go.sum\n", read(t, filepath.Dir(out.Name()), "out"))
}

func TestMain_FailureExitsNonZero(t *testing.T) {
	self, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), self, "check", "-dir", t.TempDir())
	cmd.Env = append(os.Environ(), asCommandEnv+"=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var exit *exec.ExitError
	require.ErrorAs(t, cmd.Run(), &exit)
	require.Equal(t, 1, exit.ExitCode())
	require.Contains(t, stderr.String(), "pluginlock: read the plugin lock: ")
	require.Empty(t, stdout.String())
}

func TestCheck_Files(t *testing.T) {
	t.Run("vendor directory", func(t *testing.T) {
		dir, _ := newDistribution(t)
		require.NoError(t, os.Mkdir(filepath.Join(dir, "vendor"), 0o755))
		requireRefused(t, dir, errVendored, "vendor")
	})
	t.Run("invalid lock", func(t *testing.T) {
		dir, _ := newDistribution(t)
		edit(t, dir, lock.FileName, "apiVersion: v1", "apiVersion: v0")
		requireRefused(t, dir, lock.ErrInvalid, lock.FileName)
	})
	t.Run("no go.sum", func(t *testing.T) {
		dir, _ := newDistribution(t)
		require.NoError(t, os.Remove(filepath.Join(dir, "go.sum")))
		requireRefused(t, dir, lock.ErrDigestMismatch, "example.reference")
	})
	for _, name := range []string{lock.FileName, "go.mod"} {
		t.Run("no "+name, func(t *testing.T) {
			dir, _ := newDistribution(t)
			require.NoError(t, os.Remove(filepath.Join(dir, name)))
			requireRefused(t, dir, os.ErrNotExist, name)
		})
	}
	t.Run("go.sum unreadable", func(t *testing.T) {
		dir, _ := newDistribution(t)
		require.NoError(t, os.Remove(filepath.Join(dir, "go.sum")))
		require.NoError(t, os.Mkdir(filepath.Join(dir, "go.sum"), 0o755))
		_, err := runCheck(t, dir)
		require.ErrorContains(t, err, "read the module digests")
	})
}

func TestCheck_Cancelled(t *testing.T) {
	dir, _ := newDistribution(t)
	edit(t, dir, "go.mod", "go 1.25\n", "go 1.25\n\nrequire example.com/missing v0.1.0\n")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, run(ctx, []string{"check", "-dir", dir}, &bytes.Buffer{}), context.Canceled)
}

func TestRun_Usage(t *testing.T) {
	for name, args := range map[string][]string{
		"no command":      nil,
		"unknown command": {"generate"},
		"unknown flag":    {"check", "-lock", "x"},
		"extra argument":  {"check", "here"},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, run(t.Context(), args, &bytes.Buffer{}), errUsage)
		})
	}
	require.ErrorIs(t, run(t.Context(), []string{"check", "-h"}, &bytes.Buffer{}), flag.ErrHelp)
}

type brokenWriter struct{ err error }

func (w brokenWriter) Write([]byte) (int, error) { return 0, w.err }

func TestRun_ReportsWriteFailure(t *testing.T) {
	dir, _ := newDistribution(t)
	errWrite := errors.New("closed")
	require.ErrorIs(t, run(t.Context(), []string{"check", "-dir", dir}, brokenWriter{errWrite}), errWrite)
}
