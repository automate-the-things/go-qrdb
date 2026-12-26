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
//
// `sbom generate` writes a CycloneDX JSON SBOM per release artifact, read from
// the artifact itself (`make sbom`, `make sbom-image`).
package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	name, command, args := "licence-check", run, os.Args[1:]
	if len(args) > 0 && args[0] == "generate" {
		name, command, args = "sbom", generate, args[1:]
	}
	if err := command(args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, name+":", err)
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
	if deps, err = withoutOwnLicence(deps, fs.Args()); err != nil {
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

// withoutOwnLicence drops from deps each module that is itself one of the
// checked directories dirs: the project's own licence is not a dependency's.
// Any other licence in such a module is of code it bundles, and stays.
func withoutOwnLicence(deps []dependency, dirs []string) ([]dependency, error) {
	own := map[string]bool{}
	for _, dir := range dirs {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return nil, fmt.Errorf("resolve the module directory %s: %w", dir, err)
		}
		own[abs] = true
	}
	var out []dependency
	for _, d := range deps {
		if d.Local && own[d.Source] {
			text, err := os.ReadFile(filepath.Join(licenceRoot(d.Source), "LICENSE"))
			if err != nil {
				return nil, fmt.Errorf("read the project's licence for %s: %w", d.Name, err)
			}
			ours := classify(string(text))
			d.Licences = slices.DeleteFunc(slices.Clone(d.Licences), func(id string) bool { return slices.Contains(ours, id) })
			if len(d.Licences) == 0 {
				continue
			}
		}
		out = append(out, d)
	}
	return out, nil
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
		if p.License != "" {
			d.Licences = expressionTerms(p.License)
		}
		deps = append(deps, d)
	}
	return deps, nil
}

// The part of CycloneDX 1.6 an SBOM of this repository uses.
type (
	bom struct {
		Format      string      `json:"bomFormat"`
		SpecVersion string      `json:"specVersion"`
		Version     int         `json:"version"`
		Metadata    metadata    `json:"metadata"`
		Components  []component `json:"components"`
	}
	metadata struct {
		Timestamp string    `json:"timestamp"`
		Component component `json:"component"`
	}
	component struct {
		Type       string          `json:"type"`
		Ref        string          `json:"bom-ref"`
		Name       string          `json:"name"`
		Version    string          `json:"version"`
		Scope      string          `json:"scope,omitempty"`
		Hashes     []hash          `json:"hashes,omitempty"`
		Licenses   []licenceChoice `json:"licenses,omitempty"`
		PURL       string          `json:"purl,omitempty"`
		Properties []property      `json:"properties,omitempty"`
	}
	hash struct {
		Algorithm string `json:"alg"`
		Content   string `json:"content"`
	}
	licenceChoice struct {
		License    *licence `json:"license,omitempty"`
		Expression string   `json:"expression,omitempty"`
	}
	licence struct {
		ID   string `json:"id,omitempty"`
		Name string `json:"name,omitempty"`
	}
	property struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}
)

// spdx reports whether id is an SPDX id classify can return. CycloneDX takes
// any other licence by name alone.
func spdx(id string) bool {
	if slices.Contains([]string{"MIT", "MIT-0", "BSD-2-Clause", "BSD-3-Clause", "BSD-4-Clause", "ISC", "0BSD"}, id) {
		return true
	}
	for _, p := range phrases {
		if p.id == id {
			return !strings.HasPrefix(id, "LicenseRef-")
		}
	}
	return false
}

// licenceChoices writes the licences that all apply to a dependency. CycloneDX
// takes a list of licences or one expression, so a choice makes it one.
func licenceChoices(ids []string) []licenceChoice {
	if len(ids) == 0 {
		ids = []string{unknownLicence}
	}
	if slices.ContainsFunc(ids, func(id string) bool { return strings.Contains(id, " OR ") }) {
		terms := slices.Clone(ids)
		for i, id := range terms {
			switch {
			case id == unknownLicence:
				terms[i] = "LicenseRef-" + unknownLicence
			case strings.Contains(id, " OR ") && len(ids) > 1:
				terms[i] = "(" + id + ")"
			}
		}
		return []licenceChoice{{Expression: strings.Join(terms, " AND ")}}
	}
	var out []licenceChoice
	for _, id := range ids {
		if spdx(id) {
			out = append(out, licenceChoice{License: &licence{ID: id}})
		} else {
			out = append(out, licenceChoice{License: &licence{Name: id}})
		}
	}
	return out
}

// purl returns the package URL of a dependency.
func purl(d dependency) string {
	name, version, qualifiers := d.Name, d.Version, ""
	switch {
	case name == standardLibrary:
		version = strings.TrimPrefix(version, "go")
	case d.Ecosystem == "deb":
		distribution, _, _ := strings.Cut(d.Distro, "-")
		name = distribution + "/" + name
		qualifiers = "?arch=" + url.QueryEscape(d.Arch) + "&distro=" + url.QueryEscape(d.Distro)
	}
	parts := strings.Split(name, "/")
	for i, p := range parts {
		parts[i] = url.QueryEscape(p)
	}
	return "pkg:" + d.Ecosystem + "/" + strings.Join(parts, "/") + "@" + url.QueryEscape(version) + qualifiers
}

// components writes each dependency once, sorted by package URL. One that npm
// installs only to build or test the package is marked excluded.
func components(deps []dependency) []component {
	byRef := map[string]component{}
	for _, d := range deps {
		c := component{Type: "library", Ref: purl(d), Name: d.Name, Version: d.Version, Licenses: licenceChoices(d.Licences)}
		c.PURL = c.Ref
		if d.Ecosystem == "npm" && !d.Shipped {
			c.Scope = "excluded"
		}
		if seen, ok := byRef[c.Ref]; !ok || seen.Scope != "" {
			byRef[c.Ref] = c
		}
	}
	out := make([]component, 0, len(byRef))
	for _, c := range byRef {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b component) int { return strings.Compare(a.Ref, b.Ref) })
	return out
}

// generator holds what the SBOMs of one release share.
type generator struct {
	version, lock, imageID string
	released               time.Time
	licences               func() (map[string][]string, error)
}

// generate writes one SBOM for each "<kind> <source> <output>" it is given:
//
//	module  a module's directory: every module its builds and tests resolve
//	binary  a Go binary: the modules linked into it
//	tarball a gzipped tar: the modules linked into the Go binaries in it
//	npm     a packed npm package: the packages of its -lock file
//	image   an image's exported file system: the modules linked into its Go
//	        binaries, and its Debian packages
func generate(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sbom generate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	g := generator{licences: sync.OnceValues(func() (map[string][]string, error) { return moduleLicences(".") })}
	fs.StringVar(&g.version, "version", "", "the release's version, without a leading v")
	epoch := fs.Int64("epoch", 0, "the released commit's Unix time")
	fs.StringVar(&g.lock, "lock", "", "the package-lock.json an npm package was built with")
	fs.StringVar(&g.imageID, "image-id", "", "the image's ID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	g.released = time.Unix(*epoch, 0).UTC()
	jobs := slices.Collect(slices.Chunk(fs.Args(), 3))
	if g.version == "" || len(jobs) == 0 || fs.NArg()%3 != 0 {
		return errors.New("usage: sbom generate -version <version> [flags] (<kind> <source> <output>)..., one group of three per artifact")
	}
	errs := make([]error, len(jobs))
	var wg sync.WaitGroup
	for i, job := range jobs {
		wg.Go(func() {
			if err := g.write(job[0], job[1], job[2]); err != nil {
				errs[i] = fmt.Errorf("%s %s: %w", job[0], job[1], err)
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "sbom: wrote %d SBOMs\n", len(jobs))
	return nil
}

// write writes the SBOM of one artifact to out.
func (g *generator) write(kind, source, out string) error {
	subject, deps, err := g.read(kind, source)
	if err != nil {
		return err
	}
	subject.Ref = "artifact:" + subject.Name
	subject.Version = g.version
	for i := range deps {
		if deps[i].Local {
			deps[i].Version = "v" + g.version
		}
	}
	doc := bom{
		Format: "CycloneDX", SpecVersion: "1.6", Version: 1,
		Metadata:   metadata{Timestamp: g.released.Format(time.RFC3339), Component: subject},
		Components: components(deps),
	}
	var text bytes.Buffer
	enc := json.NewEncoder(&text)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return fmt.Errorf("encode the SBOM: %w", err)
	}
	f, err := os.Create(out)
	if err != nil {
		return fmt.Errorf("create the SBOM: %w", err)
	}
	_, err = f.Write(text.Bytes())
	return errors.Join(err, f.Close())
}

// read returns the artifact as a component, and what it holds or resolves.
func (g *generator) read(kind, source string) (component, []dependency, error) {
	switch kind {
	case "module":
		name, err := output(exec.Command("go", "list", "-m"), source)
		if err != nil {
			return component{}, nil, err
		}
		c := component{Type: "library", Name: strings.TrimSpace(string(name))}
		c.PURL = purl(dependency{Ecosystem: "golang", Name: c.Name, Version: "v" + g.version})
		deps, err := resolved(source)
		return c, deps, err
	case "image":
		licences, err := g.licences()
		if err != nil {
			return component{}, nil, err
		}
		f, err := os.Open(source)
		if err != nil {
			return component{}, nil, err
		}
		defer func() { _ = f.Close() }() // read only: nothing to lose
		c := component{Type: "container", Name: "go-qrdb"}
		if g.imageID != "" {
			c.Properties = []property{{Name: "go-qrdb:image-id", Value: g.imageID}}
		}
		deps, err := packed(f, licences)
		return c, deps, err
	case "binary", "tarball", "npm":
		body, err := os.ReadFile(source)
		if err != nil {
			return component{}, nil, err
		}
		sum := sha256.Sum256(body)
		c := component{
			Type: "application", Name: filepath.Base(source),
			Hashes: []hash{{Algorithm: "SHA-256", Content: hex.EncodeToString(sum[:])}},
		}
		if kind == "npm" {
			c.Type = "library"
			deps, err := npmDependencies(g.lock)
			return c, deps, err
		}
		licences, err := g.licences()
		if err != nil {
			return component{}, nil, err
		}
		if kind == "binary" {
			info, err := buildinfo.Read(bytes.NewReader(body))
			if err != nil {
				return component{}, nil, fmt.Errorf("read the build information: %w", err)
			}
			deps, err := linkedModules(info, licences)
			return c, deps, err
		}
		z, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return component{}, nil, fmt.Errorf("read the tarball: %w", err)
		}
		deps, err := packed(z, licences)
		return c, deps, err
	default:
		return component{}, nil, errors.New("the kind is not module, binary, tarball, npm or image")
	}
}
