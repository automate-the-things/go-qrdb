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

// Command sbom checks the licence of every resolved dependency of this
// repository's Go modules and npm packages against docs/licence-allowlist
// (`make licence-check`). It reads each licence from the dependency's own
// source, and refuses a dependency whose licence it cannot identify.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "licence-check:", err)
		os.Exit(1)
	}
}

// list is a repeatable string flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, " ") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sbom", flag.ContinueOnError)
	fs.SetOutput(stderr)
	file := fs.String("allowlist", "docs/licence-allowlist", "the licence allowlist")
	var tagSets, released, locks list
	fs.Var(&tagSets, "tags", "a comma-separated tag set released code builds with (repeatable)")
	fs.Var(&released, "released", "a module directory whose packages are released (repeatable)")
	fs.Var(&locks, "npm", "a package-lock.json (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		return errors.New("name at least one module directory")
	}
	text, err := os.ReadFile(*file)
	if err != nil {
		return fmt.Errorf("read the allowlist: %w", err)
	}
	allow, err := parseAllowlist(string(text))
	if err != nil {
		return fmt.Errorf("%s: %w", *file, err)
	}
	if allow.buildTestExceptions() && (len(tagSets) == 0 || len(released) == 0) {
		return errors.New("a build-test exception needs -released and -tags to tell what ships")
	}
	deps, err := goDependencies(fs.Args())
	if err != nil {
		return err
	}
	// Every Go dependency counts as shipped unless an exception asks for the
	// difference and no released package imports it.
	shipped := map[string]bool{}
	if allow.buildTestExceptions() {
		for _, dir := range released {
			mods, err := shippedModules(dir, tagSets)
			if err != nil {
				return err
			}
			for m := range mods {
				shipped[m] = true
			}
		}
	}
	for i := range deps {
		deps[i].Shipped = !allow.buildTestExceptions() || shipped[deps[i].Name]
	}
	for _, lock := range locks {
		more, err := npmDependencies(lock)
		if err != nil {
			return err
		}
		deps = append(deps, more...)
	}
	if found := allow.findings(deps); len(found) > 0 {
		for _, f := range found {
			fmt.Fprintln(stderr, "licence-check:", f)
		}
		return fmt.Errorf("%d findings; replace the dependency, or ask the owner for an exception in %s", len(found), *file)
	}
	fmt.Fprintf(stdout, "licence-check: OK: %d resolved dependencies, every licence allowed by %s\n", len(deps), *file)
	return nil
}

// goDependencies resolves every module directory, side by side.
func goDependencies(dirs []string) ([]dependency, error) {
	deps := make([][]dependency, len(dirs))
	errs := make([]error, len(dirs))
	var wg sync.WaitGroup
	for i, dir := range dirs {
		wg.Go(func() { deps[i], errs[i] = resolved(dir) })
	}
	wg.Wait()
	var all []dependency
	for _, d := range deps {
		all = append(all, d...)
	}
	return all, errors.Join(errs...)
}

// npmDependencies reads every package of a package-lock.json (version 2 or 3).
// npm records each package's licence, and marks one only devDependencies need.
func npmDependencies(path string) ([]dependency, error) {
	text, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the npm lock file: %w", err)
	}
	var lock struct {
		Packages map[string]struct {
			Version string
			License string
			Dev     bool
		}
	}
	if err := json.Unmarshal(text, &lock); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if len(lock.Packages) == 0 {
		return nil, fmt.Errorf("%s lists no packages; want lockfileVersion 2 or 3", path)
	}
	var deps []dependency
	for at, p := range lock.Packages {
		if at == "" {
			continue // the package itself
		}
		name := at[strings.LastIndex("/"+at, "/node_modules/")+len("node_modules/"):]
		d := dependency{Ecosystem: "npm", Name: name, Version: p.Version, Shipped: !p.Dev}
		if l := strings.Trim(p.License, "()"); l != "" {
			d.Licences = strings.Split(l, " AND ")
		}
		deps = append(deps, d)
	}
	return deps, nil
}
