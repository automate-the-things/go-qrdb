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
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// dependency is one resolved dependency of an artifact or a module.
type dependency struct {
	Ecosystem string // "golang", "npm" or "deb"
	Name      string
	Version   string
	Licences  []string // all of them apply; each an SPDX id or an OR of ids
	Shipped   bool     // false only when no released artifact can hold it
	Arch      string   // a deb package's architecture
	Distro    string   // a deb package's distribution and release, as debian-12
	Local     bool     // built from this repository's tree, so at the release's own version
	File      string   // a file taken from the package without installing it
	SHA256    string   // that file's digest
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
		deps = append(deps, dependency{Ecosystem: "golang", Name: m.Path, Version: m.Version, Local: local})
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

// standardLibrary names the Go standard library as a dependency of a binary.
const standardLibrary = "stdlib"

// moduleLicences returns the licences of every module the module in dir
// resolves, and of the Go standard library, keyed "path version" and
// standardLibrary.
func moduleLicences(dir string) (map[string][]string, error) {
	deps, err := resolved(dir)
	if err != nil {
		return nil, err
	}
	goroot, err := output(exec.Command("go", "env", "GOROOT"), dir)
	if err != nil {
		return nil, err
	}
	text, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(goroot)), "LICENSE"))
	if err != nil {
		return nil, fmt.Errorf("read the Go standard library's licence: %w", err)
	}
	licences := map[string][]string{standardLibrary: classify(string(text))}
	for _, d := range deps {
		licences[d.Name+" "+d.Version] = d.Licences
	}
	return licences, nil
}

// linkedModules returns the standard library and every module linked into a Go
// binary, from the build information the linker recorded in it. A module that
// licences does not hold means the binary was not built from this tree.
func linkedModules(info *buildinfo.BuildInfo, licences map[string][]string) ([]dependency, error) {
	version, _, _ := strings.Cut(info.GoVersion, " ") // an experiment list may follow
	deps := []dependency{{Ecosystem: "golang", Name: standardLibrary, Version: version, Licences: licences[standardLibrary], Shipped: true}}
	for _, m := range info.Deps {
		// A directory of this repository; the linker records it as (devel).
		local := m.Replace != nil && (m.Replace.Version == "" || m.Replace.Version == "(devel)")
		if m.Replace != nil && !local {
			return nil, fmt.Errorf("%s was built with %s replaced by %s", info.Path, m.Path, m.Replace.Path)
		}
		ids, ok := licences[m.Path+" "+m.Version]
		if !ok {
			return nil, fmt.Errorf("%s links %s@%s, which this tree does not resolve", info.Path, m.Path, m.Version)
		}
		deps = append(deps, dependency{Ecosystem: "golang", Name: m.Path, Version: m.Version, Licences: ids, Shipped: true, Local: local})
	}
	return deps, nil
}

// An image that takes the CA bundle of another one has no ca-certificates in
// its package database. caRecord, in dpkg's format, names the package the
// bundle comes from and the bundle's SHA-256 (the Dockerfile writes it).
const (
	caBundle = "etc/ssl/certs/ca-certificates.crt"
	caRecord = "var/lib/dpkg/status.d/ca-certificates"
)

var (
	// docFile matches a Debian package's documentation directory, or the
	// copyright file in it.
	docFile = regexp.MustCompile(`^usr/share/doc/([^/]+)(/copyright)?$`)
	// debField is a licence a machine-readable copyright file names.
	debField = regexp.MustCompile(`(?m)^License:[ \t]*(\S.*?)[ \t]*$`)
	// debCommon is a reference to a licence text every Debian system holds.
	debCommon = regexp.MustCompile(`/usr/share/common-licenses/([A-Za-z]+(?:-[0-9]+(?:\.[0-9]+)*)?)`)
)

// debLicences returns the licences a Debian copyright file names, in Debian's
// own names where it uses them.
func debLicences(text string) []string {
	matches := debField.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		matches = debCommon.FindAllStringSubmatch(text, -1)
	}
	var ids []string
	for _, m := range matches {
		ids = append(ids, m[1])
	}
	if len(ids) == 0 {
		ids = classify(text)
	}
	if len(ids) == 0 {
		ids = []string{unknownLicence}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// fields reads "key<sep>value" lines; a line that starts with a space
// continues the value before it and is skipped.
func fields(text, sep string) map[string]string {
	f := map[string]string{}
	for line := range strings.Lines(text) {
		if k, v, ok := strings.Cut(line, sep); ok && !strings.HasPrefix(line, " ") {
			f[k] = strings.Trim(strings.TrimSpace(v), `"`)
		}
	}
	return f
}

// packed returns what the files in a tar hold: the modules linked into each Go
// binary, and each installed Debian package when it is an image's file system.
// A tar with no Go binary is refused: every one the release ships has one. So
// is one whose CA bundle has no record of its package, or another's.
func packed(r io.Reader, licences map[string][]string) ([]dependency, error) {
	var deps []dependency
	var status, release, record, bundleSum string
	bundle := false
	copyrights := map[string]string{} // Debian package -> its copyright file
	links := map[string]string{}      // Debian package -> the one whose documentation it shares
	for tr := tar.NewReader(r); ; {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read the tar: %w", err)
		}
		name := strings.TrimPrefix(path.Clean("/"+h.Name), "/")
		bundle = bundle || name == caBundle
		doc := docFile.FindStringSubmatch(name)
		if h.Typeflag == tar.TypeSymlink || h.Typeflag == tar.TypeLink {
			if doc != nil {
				links[doc[1]] = path.Base(strings.TrimSuffix(h.Linkname, "/copyright"))
			}
			continue
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			return nil, fmt.Errorf("read %s in the tar: %w", name, err)
		}
		switch {
		case doc != nil:
			copyrights[doc[1]] = string(body)
		case name == "var/lib/dpkg/status":
			status = string(body)
		case name == "usr/lib/os-release":
			release = string(body)
		case name == caRecord:
			record = string(body)
		case name == caBundle:
			sum := sha256.Sum256(body)
			bundleSum = hex.EncodeToString(sum[:])
		case bytes.HasPrefix(body, []byte("\x7fELF")):
			info, err := buildinfo.Read(bytes.NewReader(body))
			if err != nil {
				continue // not a Go binary: a Debian package's
			}
			linked, err := linkedModules(info, licences)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			deps = append(deps, linked...)
		}
	}
	if len(deps) == 0 {
		return nil, errors.New("the tar holds no Go binary")
	}
	system := fields(release, "=")
	for stanza := range strings.SplitSeq(status, "\n\n") {
		f := fields(stanza, ":")
		if !strings.HasSuffix(f["Status"], " installed") {
			continue
		}
		from := f["Package"]
		if to, ok := links[from]; ok {
			from = to
		}
		deps = append(deps, dependency{
			Ecosystem: "deb", Name: f["Package"], Version: f["Version"], Licences: debLicences(copyrights[from]),
			Shipped: true, Arch: f["Architecture"], Distro: system["ID"] + "-" + system["VERSION_ID"],
		})
	}
	if bundle {
		f := fields(record, ":")
		if f["Package"] == "" || f["Version"] == "" || f["Architecture"] == "" {
			return nil, fmt.Errorf("the image has /%s and no record of its package in /%s", caBundle, caRecord)
		}
		if bundleSum == "" || f["Bundle-SHA256"] != bundleSum {
			return nil, fmt.Errorf("/%s is not the file /%s records", caBundle, caRecord)
		}
		deps = append(deps, dependency{
			Ecosystem: "deb", Name: f["Package"], Version: f["Version"], Licences: debLicences(copyrights[f["Package"]]),
			Shipped: true, Arch: f["Architecture"], Distro: system["ID"] + "-" + system["VERSION_ID"],
			File: "/" + caBundle, SHA256: bundleSum,
		})
	}
	return deps, nil
}
