/*
 * Copyright 2026 Jeremy Hahn
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// dependency is one resolved dependency of an artifact or a module.
type dependency struct {
	Ecosystem string // "golang" or "npm"
	Name      string
	Version   string
	Licences  []string // all of them apply; each an SPDX id or an OR of ids
	Shipped   bool     // false only when no released artifact can hold it
}

// goModule is the part of `go list -m -json` and `go mod download -json` read here.
type goModule struct {
	Path    string
	Version string
	Main    bool
	Dir     string
	Replace *goModule
}

// output runs a go command in the module directory dir, with env on top of the
// process environment, and returns what it prints.
func output(cmd *exec.Cmd, dir string, env ...string) ([]byte, error) {
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "GOWORK=off"), env...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%s in %s: %w: %s", strings.Join(cmd.Args, " "), dir, err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// decodeModules reads the concatenated JSON objects the go command prints.
func decodeModules(out []byte) ([]goModule, error) {
	dec := json.NewDecoder(bytes.NewReader(out))
	var mods []goModule
	for {
		var m goModule
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return mods, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode the go command's module list: %w", err)
		}
		mods = append(mods, m)
	}
}

// zipped returns the "path version" of every module go.sum holds a content
// hash for: the modules whose packages the module's builds and tests can read
// under any build tag. `go mod tidy` keeps the set exact (make check-mod-tidy).
func zipped(gosum string) map[string]bool {
	sums := map[string]bool{}
	for line := range strings.Lines(gosum) {
		f := strings.Fields(line)
		if len(f) == 3 && !strings.HasSuffix(f[1], "/go.mod") {
			sums[f[0]+" "+f[1]] = true
		}
	}
	return sums
}

// resolved returns every module, but the one in directory module itself, that
// its builds and tests resolve, whatever the build tags, each with its licences.
func resolved(module string) ([]dependency, error) {
	out, err := output(exec.Command("go", "list", "-mod=readonly", "-m", "-json", "all"), module)
	if err != nil {
		return nil, err
	}
	mods, err := decodeModules(out)
	if err != nil {
		return nil, err
	}
	gosum, err := os.ReadFile(filepath.Join(module, "go.sum"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read go.sum of %s: %w", module, err)
	}
	sums := zipped(string(gosum))
	var deps []dependency
	var sources, missing []string // each dependency's source; those not in the module cache
	for _, m := range mods {
		if m.Main {
			continue
		}
		src := m
		if m.Replace != nil {
			src = *m.Replace
		}
		local := m.Replace != nil && m.Replace.Version == ""
		if !sums[src.Path+" "+src.Version] && !local {
			continue // only its go.mod was read: no package of it is resolved
		}
		dir := src.Dir
		if local {
			dir = licenceRoot(dir)
		} else if dir == "" {
			dir = src.Path + "@" + src.Version
			missing = append(missing, dir)
		}
		deps = append(deps, dependency{Ecosystem: "golang", Name: m.Path, Version: m.Version})
		sources = append(sources, dir)
	}
	fetched, err := download(module, missing)
	if err != nil {
		return nil, err
	}
	for i, dir := range sources {
		if at, ok := fetched[dir]; ok {
			dir = at
		}
		if deps[i].Licences, err = licencesOnce(dir); err != nil {
			return nil, err
		}
	}
	return deps, nil
}

// licenceRoot returns dir, or its nearest parent that holds a LICENSE file: a
// local replacement's source is this repository's, under its LICENSE when it
// carries none of its own.
func licenceRoot(dir string) string {
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(filepath.Join(d, "LICENSE")); err == nil {
			return d
		}
		if d == filepath.Dir(d) {
			return dir
		}
	}
}

// download fetches each "path@version" of versions into the module cache, and
// returns its source directory there.
func download(dir string, versions []string) (map[string]string, error) {
	if len(versions) == 0 {
		return nil, nil
	}
	cmd := exec.Command("go", "mod", "download", "-json")
	cmd.Args = append(cmd.Args, versions...)
	out, err := output(cmd, dir)
	if err != nil {
		return nil, err
	}
	mods, err := decodeModules(out)
	if err != nil {
		return nil, err
	}
	dirs := map[string]string{}
	for _, m := range mods {
		dirs[m.Path+"@"+m.Version] = m.Dir
	}
	for _, v := range versions {
		if dirs[v] == "" {
			return nil, fmt.Errorf("go mod download in %s reports no source for %s", dir, v)
		}
	}
	return dirs, nil
}

// shippedModules returns the paths of the modules that supply a package to the
// non-test build of the module in dir under any of tagSets.
func shippedModules(dir string, tagSets []string) (map[string]bool, error) {
	shipped := map[string]bool{}
	for _, tags := range tagSets {
		cmd := exec.Command("go", "list", "-deps", "-f", "{{with .Module}}{{.Path}}{{end}}", "./...")
		out, err := output(cmd, dir, "GOFLAGS=-tags="+tags)
		if err != nil {
			return nil, err
		}
		for _, p := range strings.Fields(string(out)) {
			shipped[p] = true
		}
	}
	return shipped, nil
}
