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
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"go/version"
	"path/filepath"
	"strings"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
)

// ManifestName is the plugin manifest at the root of a plugin module. A
// required module that holds one is a plugin.
const ManifestName = "plugin.yaml"

// minGoVersion is the first language version whose go.mod names every module
// the build takes a package from, direct or not.
const minGoVersion = "go1.17"

var (
	// ErrModuleFiles reports a go.mod or go.sum the lock cannot be checked
	// against.
	ErrModuleFiles = errors.New("cannot check the plugin lock against the module files")
	// ErrNotRequired reports a locked plugin go.mod does not require.
	ErrNotRequired = errors.New("go.mod does not require the plugin")
	// ErrVersionMismatch reports a go.mod version that is not the locked one.
	ErrVersionMismatch = errors.New("the version in go.mod is not the locked one")
	// ErrDigestMismatch reports a go.sum digest that is missing or is not the
	// locked one.
	ErrDigestMismatch = errors.New("the digest in go.sum is not the locked one")
	// ErrReplaced reports a locked plugin under a replace directive. A
	// replaced module is not the locked one, and a directory has no digest.
	ErrReplaced = errors.New("go.mod replaces the plugin")
	// ErrNotLocked reports a required plugin module the lock does not hold.
	ErrNotLocked = errors.New("go.mod requires a plugin the lock does not hold")
)

// Source is where the content of one required module comes from.
type Source struct {
	// Path is the module path, or the directory of a filesystem replacement
	// as go.mod writes it.
	Path string
	// Version is the module version; empty for a filesystem replacement.
	Version string
}

// ModuleFiles is what the build of a distribution is resolved from.
type ModuleFiles struct {
	// GoMod and GoSum are the contents of the main module's go.mod and go.sum.
	GoMod []byte
	GoSum []byte
	// IsPlugin reports whether a module holds a plugin manifest
	// (ManifestName) at its root.
	IsPlugin func(Source) (bool, error)
}

// Check fails when the modules differ from the lock. Each locked plugin must
// be required by go.mod at the locked version, not replaced, with the locked
// digest in go.sum, and go.mod must require no other plugin. It returns every
// difference, joined, each a *PluginError; IsPlugin is not called when a
// locked plugin differs.
func (l *Lock) Check(files ModuleFiles) error {
	if err := l.Validate(); err != nil {
		return err
	}
	if files.IsPlugin == nil {
		return fmt.Errorf("%w: IsPlugin is not set", ErrModuleFiles)
	}
	mod, err := modfile.Parse("go.mod", files.GoMod, nil)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrModuleFiles, err)
	}
	if mod.Go == nil || version.Compare("go"+mod.Go.Version, minGoVersion) < 0 {
		return fmt.Errorf("%w: go.mod needs a go directive of 1.17 or later, which lists every module of the build", ErrModuleFiles)
	}
	sums, err := parseSums(files.GoSum)
	if err != nil {
		return err
	}
	if err := l.checkLocked(mod, sums); err != nil {
		return err
	}
	return l.checkUnlocked(mod, files.IsPlugin)
}

// checkLocked compares every entry with go.mod and go.sum.
func (l *Lock) checkLocked(mod *modfile.File, sums map[module.Version]string) error {
	required := make(map[string]string, len(mod.Require))
	for _, r := range mod.Require {
		required[r.Mod.Path] = r.Mod.Version
	}
	var errs []error
	for _, e := range l.Plugins {
		if err := e.checkModule(mod, required, sums); err != nil {
			errs = append(errs, &PluginError{ID: e.ID, Repository: e.Repository, Err: err})
		}
	}
	return errors.Join(errs...)
}

func (e Entry) checkModule(mod *modfile.File, required map[string]string, sums map[module.Version]string) error {
	got, ok := required[e.Repository]
	if !ok {
		return ErrNotRequired
	}
	if got != e.Version {
		return fmt.Errorf("%w: go.mod has %s, the lock %s", ErrVersionMismatch, got, e.Version)
	}
	m := module.Version{Path: e.Repository, Version: e.Version}
	if src := sourceOf(mod, m); src != (Source{Path: m.Path, Version: m.Version}) {
		return fmt.Errorf("%w: with %s", ErrReplaced, strings.TrimSpace(src.Path+" "+src.Version))
	}
	sum, ok := sums[m]
	if !ok {
		return fmt.Errorf("%w: go.sum has none for %s, the lock %s", ErrDigestMismatch, e.Version, e.Digest)
	}
	if sum != e.Digest {
		return fmt.Errorf("%w: go.sum has %s, the lock %s", ErrDigestMismatch, sum, e.Digest)
	}
	return nil
}

// checkUnlocked looks for a plugin among the required modules that have no
// entry.
func (l *Lock) checkUnlocked(mod *modfile.File, isPlugin func(Source) (bool, error)) error {
	locked := make(map[string]bool, len(l.Plugins))
	for _, e := range l.Plugins {
		locked[e.Repository] = true
	}
	var errs []error
	for _, r := range mod.Require {
		if locked[r.Mod.Path] {
			continue
		}
		plugin, err := isPlugin(sourceOf(mod, r.Mod))
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%w: look for %s in %s: %w", ErrModuleFiles, ManifestName, r.Mod, err))
		case plugin:
			errs = append(errs, &PluginError{Repository: r.Mod.Path, Err: fmt.Errorf("%w: at %s", ErrNotLocked, r.Mod.Version)})
		}
	}
	return errors.Join(errs...)
}

// sourceOf applies go.mod's replace directives to m. One that names the
// version wins over one that names the path alone.
func sourceOf(mod *modfile.File, m module.Version) Source {
	src := Source{Path: m.Path, Version: m.Version}
	for _, r := range mod.Replace {
		if r.Old.Path != m.Path {
			continue
		}
		if r.Old.Version == m.Version {
			return Source{Path: r.New.Path, Version: r.New.Version}
		}
		if r.Old.Version == "" {
			src = Source{Path: r.New.Path, Version: r.New.Version}
		}
	}
	return src
}

// parseSums reads the module digests of a go.sum; the /go.mod lines keep
// their suffix in the version and so match no module.
func parseSums(data []byte) (map[module.Version]string, error) {
	sums := map[module.Version]string{}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		if len(f) != 3 {
			return nil, fmt.Errorf("%w: go.sum line %d has %d fields, want 3", ErrModuleFiles, n, len(f))
		}
		m := module.Version{Path: f[0], Version: f[1]}
		if have, ok := sums[m]; ok && have != f[2] {
			return nil, fmt.Errorf("%w: go.sum line %d: a second digest for %s", ErrModuleFiles, n, m)
		}
		sums[m] = f[2]
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%w: read go.sum: %w", ErrModuleFiles, err)
	}
	return sums, nil
}

// Dir returns the directory of a filesystem replacement, resolved against the
// main module's root, and false for a module that has a version.
func (s Source) Dir(root string) (string, bool) {
	if s.Version != "" {
		return "", false
	}
	if filepath.IsAbs(s.Path) {
		return s.Path, true
	}
	return filepath.Join(root, s.Path), true
}
