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

// Command pluginlock checks a distribution's modules against its plugin lock
// file (package lock).
//
// Usage, in the directory of the distribution's go.mod:
//
//	go run github.com/jeremyhahn/go-qrdb/sdk/go/plugin/lock/cmd/pluginlock check
//	pluginlock check -dir path/to/distribution
//
// It fails, naming the plugin, when a locked plugin is not required by go.mod
// at the locked version, is replaced, or has another digest in go.sum, and
// when go.mod requires a plugin the lock does not hold. It downloads the
// required modules to look for their manifests and changes no file of the
// distribution. The build it checks is the module's own: a workspace (go.work)
// is ignored, and a vendor directory is refused because the toolchain does not
// verify vendored files against go.sum.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/lock"
)

const usage = "usage: pluginlock check [-dir directory]"

var (
	errUsage    = errors.New(usage)
	errVendored = errors.New("the distribution has a vendor directory, whose files are not verified against go.sum")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "pluginlock:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "check" {
		return errUsage
	}
	flags := flag.NewFlagSet("check", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	dir := flags.String("dir", ".", "directory of the distribution's go.mod and "+lock.FileName)
	if err := flags.Parse(args[1:]); err != nil {
		return fmt.Errorf("%w; %w", err, errUsage)
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q; %w", flags.Arg(0), errUsage)
	}
	n, err := check(ctx, *dir)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "%s: %d plugin(s) match go.mod and go.sum\n", lock.FileName, n); err != nil {
		return fmt.Errorf("write the result: %w", err)
	}
	return nil
}

// check compares the distribution in dir with its lock and returns the number
// of plugins in it.
func check(ctx context.Context, dir string) (int, error) {
	data, err := os.ReadFile(filepath.Join(dir, lock.FileName))
	if err != nil {
		return 0, fmt.Errorf("read the plugin lock: %w", err)
	}
	l, err := lock.Parse(data)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", filepath.Join(dir, lock.FileName), err)
	}
	if _, err := os.Stat(filepath.Join(dir, "vendor")); err == nil {
		return 0, errVendored
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 0, fmt.Errorf("look for a vendor directory: %w", err)
	}
	goMod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return 0, fmt.Errorf("read the module file: %w", err)
	}
	// A module that needs no other has no go.sum.
	goSum, err := os.ReadFile(filepath.Join(dir, "go.sum"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, fmt.Errorf("read the module digests: %w", err)
	}
	mods := modules{ctx: ctx, dir: dir, goMod: goMod, goSum: goSum}
	if err := l.Check(lock.ModuleFiles{GoMod: goMod, GoSum: goSum, IsPlugin: mods.isPlugin}); err != nil {
		return 0, err
	}
	return len(l.Plugins), nil
}

// modules finds the content of the distribution's required modules.
type modules struct {
	ctx          context.Context
	dir          string
	goMod, goSum []byte
	// dirs is each downloaded module's directory in the module cache; nil
	// until the first lookup.
	dirs map[lock.Source]string
}

func (m *modules) isPlugin(src lock.Source) (bool, error) {
	dir, local := src.Dir(m.dir)
	if local {
		// A replacement that is absent must not read as "no manifest".
		if _, err := os.Stat(dir); err != nil {
			return false, fmt.Errorf("open the replacement: %w", err)
		}
	} else {
		if m.dirs == nil {
			dirs, err := download(m.ctx, m.dir, m.goMod, m.goSum)
			if err != nil {
				return false, err
			}
			m.dirs = dirs
		}
		var ok bool
		if dir, ok = m.dirs[src]; !ok {
			return false, fmt.Errorf("go mod download did not report %s@%s", src.Path, src.Version)
		}
	}
	_, err := os.Stat(filepath.Join(dir, lock.ManifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look for the manifest: %w", err)
	}
	return true, nil
}

// download fetches the modules the go.mod in dir requires, verified against
// go.sum, and returns their directories in the module cache. The command
// writes the digests it learns to go.sum, so it runs on a copy of both files.
func download(ctx context.Context, dir string, goMod, goSum []byte) (dirs map[lock.Source]string, err error) {
	tmp, err := os.MkdirTemp("", "pluginlock-")
	if err != nil {
		return nil, fmt.Errorf("make a directory for the module files: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(tmp); rmErr != nil {
			err = errors.Join(err, fmt.Errorf("remove the copied module files: %w", rmErr))
		}
	}()
	modFile := filepath.Join(tmp, "go.mod")
	if err := os.WriteFile(modFile, goMod, 0o600); err != nil {
		return nil, fmt.Errorf("copy go.mod: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "go.sum"), goSum, 0o600); err != nil {
		return nil, fmt.Errorf("copy go.sum: %w", err)
	}

	cmd := exec.CommandContext(ctx, "go", "mod", "download", "-json", "-modfile="+modFile)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	runErr := cmd.Run()

	dirs = map[lock.Source]string{}
	var failed []error
	for dec := json.NewDecoder(&stdout); ; {
		var m struct{ Path, Version, Dir, Error string }
		if err := dec.Decode(&m); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			failed = append(failed, fmt.Errorf("read the output of go mod download: %w", err))
			break
		}
		if m.Error != "" {
			failed = append(failed, fmt.Errorf("download %s@%s: %s", m.Path, m.Version, m.Error))
			continue
		}
		dirs[lock.Source{Path: m.Path, Version: m.Version}] = m.Dir
	}
	if runErr != nil {
		failed = append(failed, fmt.Errorf("go mod download: %w: %s", runErr, strings.TrimSpace(stderr.String())))
	}
	if len(failed) > 0 {
		return nil, errors.Join(failed...)
	}
	return dirs, nil
}
