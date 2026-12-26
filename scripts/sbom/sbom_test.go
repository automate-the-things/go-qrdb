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
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
)

const (
	mitText  = "MIT License\n\nPermission is hereby granted, free of charge, to any person obtaining a copy\nof this software. The above copyright notice and this permission notice shall be included.\n"
	bsdText  = "Redistribution and use in source and binary forms, with or without\nmodification, are permitted"
	gplText  = "GNU GENERAL PUBLIC LICENSE\n  Version 3, 29 June 2007\n"
	agplText = "GNU AFFERO GENERAL PUBLIC LICENSE\n  Version 3, 19 November 2007\nsee the GNU General Public License"
	iscText  = "Permission to use, copy, modify, and/or distribute this software for any purpose with or without fee is hereby granted, provided that the above copyright notice and this permission notice appear in all copies."
)

// write creates files under dir; a name ending in / is not used.
func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, text := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClassifyNamesEachLicence(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		{"MIT", mitText, "MIT"},
		{"MIT without the notice clause", "Permission is hereby granted, free of charge, to any person obtaining a copy", "MIT-0"},
		{"BSD-2", bsdText, "BSD-2-Clause"},
		{"BSD-3", bsdText + " used to endorse or promote products", "BSD-3-Clause"},
		{"BSD-4", bsdText + " All advertising materials mentioning features", "BSD-4-Clause"},
		{"ISC", iscText, "ISC"},
		{"Apache", "Apache License\n   Version 2.0, January 2004", "Apache-2.0"},
		{"MPL names the GPL as secondary", "Mozilla Public License Version 2.0\n the GNU General Public License, Version 2.0", "MPL-2.0"},
		{"GPL", gplText, "GPL-3.0"},
		{"AGPL", agplText, "AGPL-3.0"},
		{"two texts in one file", mitText + gplText, "GPL-3.0 MIT"},
		{"a GPL notice below a permissive text", mitText + "parts are under the GNU General Public License", "MIT UNKNOWN"},
		{"Commons Clause on top of Apache", "Commons Clause License Condition\nApache License Version 2.0, January 2004", "Apache-2.0 LicenseRef-Commons-Clause"},
		{"a stated choice", "SPDX-License-Identifier: Unlicense OR MIT\n\n" + mitText, "Unlicense OR MIT"},
		{"a choice beside another licence", "SPDX-License-Identifier: Unlicense OR MIT\n\n" + mitText + gplText, "GPL-3.0 Unlicense OR MIT"},
		{"a choice that names the GNU text", "SPDX-License-Identifier: MIT OR AGPL-3.0-only\n" + mitText + agplText, "MIT OR AGPL-3.0-only"},
		{"a second stated licence", "SPDX-License-Identifier: MIT OR ISC\nSPDX-License-Identifier: GPL-3.0\n" + mitText, "GPL-3.0 MIT OR ISC"},
		{"a stated licence that must apply too", "/* SPDX-License-Identifier: (MIT OR ISC) AND GPL-3.0 */\n" + mitText, "GPL-3.0 MIT OR ISC"},
		{"a stated licence nobody can read", "SPDX-License-Identifier: MIT OR\n" + mitText, "MIT UNKNOWN"},
		{"unknown", "All rights reserved.", ""},
	} {
		if got := strings.Join(classify(c.text), " "); got != c.want {
			t.Errorf("%s: classify = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestExpressionTermsKeepEveryMandatoryLicence(t *testing.T) {
	for expression, want := range map[string]string{
		"MIT":                                    "MIT",
		"(MIT)":                                  "MIT",
		"MIT AND ISC":                            "MIT|ISC",
		"(MIT OR GPL-3.0)":                       "MIT OR GPL-3.0",
		"(MIT OR ISC) AND (GPL-3.0)":             "MIT OR ISC|GPL-3.0",
		"(MIT AND GPL-3.0) OR (MIT AND ISC)":     "MIT|MIT OR ISC|GPL-3.0 OR MIT|GPL-3.0 OR ISC",
		"MIT OR ISC AND GPL-3.0":                 "MIT OR ISC|MIT OR GPL-3.0",
		"((MIT OR ISC) AND GPL-3.0) AND 0BSD":    "MIT OR ISC|GPL-3.0|0BSD",
		"Apache-2.0 WITH LLVM-exception":         "Apache-2.0 WITH LLVM-exception",
		"":                                       unknownLicence,
		"MIT OR":                                 unknownLicence,
		"MIT ISC":                                unknownLicence,
		"(MIT":                                   unknownLicence,
		"MIT)":                                   unknownLicence,
		"MIT or GPL-3.0":                         unknownLicence,
		"MIT WITH":                               unknownLicence,
		"SEE LICENSE IN LICENSE.txt":             unknownLicence,
		"MIT/GPL-3.0":                            unknownLicence,
		strings.Repeat("(a AND b) OR ", 9) + "c": unknownLicence,
	} {
		if got := strings.Join(expressionTerms(expression), "|"); got != want {
			t.Errorf("terms of %q = %q, want %q", expression, got, want)
		}
	}
}

func TestLicencesInReadsTheRootAndTheBundledCode(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"root alone", map[string]string{"LICENSE": mitText, "a.go": ""}, "MIT"},
		{"no licence file", map[string]string{"a.go": ""}, "UNKNOWN"},
		{"a licence only below the root", map[string]string{"sub/LICENSE": mitText, "sub/a.go": ""}, "MIT UNKNOWN"},
		{"an unreadable text", map[string]string{"LICENSE": "All rights reserved."}, "UNKNOWN"},
		{"bundled GPL code", map[string]string{"LICENSE": mitText, "third/COPYING": gplText, "third/src/a.c": ""}, "GPL-3.0 MIT"},
		{"a logo directory", map[string]string{"LICENSE": mitText, "assets/LICENSE.md": "Brand assets", "assets/logo.svg": ""}, "MIT"},
		{"testdata", map[string]string{"LICENSE": mitText, "testdata/LICENSE": gplText, "testdata/a.go": ""}, "MIT"},
		{"files about licences", map[string]string{"LICENSE": mitText, "licence-allowlist": "licence MIT", "license.go": "package a", "LICENSE-COMMERCIAL.md": "Pay"}, "MIT"},
	} {
		dir := t.TempDir()
		write(t, dir, c.files)
		got, err := licencesIn(dir)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if s := strings.Join(got, " "); s != c.want {
			t.Errorf("%s: licences = %q, want %q", c.name, s, c.want)
		}
	}
	if _, err := licencesIn(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Error("a missing source directory was accepted")
	}
}

func TestParseAllowlistRefusesWhatItCannotRead(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		{"empty", "# nothing\n", "allows no licence"},
		{"unknown entry", "allow MIT", "neither a licence nor an exception"},
		{"UNKNOWN as a licence", "licence UNKNOWN", "not one SPDX identifier"},
		{"two identifiers", "licence MIT ISC", "not one SPDX identifier"},
		{"missing field", "exception a | GPL-3.0 | shipped | cmd | why", "6 fields"},
		{"empty field", "exception a | GPL-3.0 | shipped | | why | owner ruling 1", "field 4"},
		{"bad scope", "exception a | GPL-3.0 | tests | cmd | why | owner ruling 1", "scope"},
		{"no approval", "exception a | GPL-3.0 | shipped | cmd | why | pending", "approval"},
		{"an unidentified licence", "exception a | UNKNOWN | shipped | cmd | why | owner ruling 1", "nobody has identified"},
	} {
		if _, err := parseAllowlist(c.text); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want it to name %q", c.name, err, c.want)
		}
	}
}

func TestFindingsHoldEveryDependencyToTheAllowlist(t *testing.T) {
	const text = "licence MIT\nlicence ISC\n" +
		"exception ship | GPL-3.0 | shipped | cmd | why | owner ruling 1\n" +
		"exception test | GPL-3.0 | build-test | test | why | owner ruling 2\n"
	dep := func(name string, shipped bool, ids ...string) dependency {
		return dependency{Ecosystem: "golang", Name: name, Version: "v1", Licences: ids, Shipped: shipped}
	}
	excepted := []dependency{dep("ship", true, "GPL-3.0"), dep("test", false, "GPL-3.0")}
	for _, c := range []struct {
		name string
		deps []dependency
		want string // the one finding; empty for none
	}{
		{"allowed", append(slices.Clone(excepted), dep("a", true, "ISC", "MIT")), ""},
		{"one alternative allowed", append(slices.Clone(excepted), dep("a", true, "Unlicense OR MIT")), ""},
		{"no alternative allowed", append(slices.Clone(excepted), dep("a", true, "GPL-2.0 OR GPL-3.0")), "GPL-2.0 OR GPL-3.0"},
		{"one of two licences off the list", append(slices.Clone(excepted), dep("a", true, "MIT", "GPL-3.0")), "golang a@v1 (shipped): licence GPL-3.0"},
		{"no licence", append(slices.Clone(excepted), dep("a", true)), "UNKNOWN"},
		{"a build-test exception on shipped code", []dependency{excepted[0], excepted[1], dep("test", true, "GPL-3.0")}, "golang test@v1 (shipped)"},
		{"an exception for another licence", append(slices.Clone(excepted), dep("ship", true, "AGPL-3.0")), "AGPL-3.0"},
		{"an exception nothing needs", excepted[:1], "no dependency needs the exception for test"},
	} {
		a, err := parseAllowlist(text)
		if err != nil {
			t.Fatal(err)
		}
		got := a.findings(c.deps)
		if c.want == "" && len(got) != 0 {
			t.Errorf("%s: findings %q, want none", c.name, got)
		}
		if c.want != "" && (len(got) != 1 || !strings.Contains(got[0], c.want)) {
			t.Errorf("%s: findings %q, want one naming %q", c.name, got, c.want)
		}
	}
}

func TestNpmDependenciesReadsTheLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "package-lock.json")
	write(t, filepath.Dir(path), map[string]string{"package-lock.json": `{"lockfileVersion":3,"packages":{
		"":{"version":"1"},
		"node_modules/a":{"version":"1","license":"(MIT OR GPL-3.0)"},
		"node_modules/a/node_modules/@s/b":{"version":"2","license":"MIT AND ISC","dev":true},
		"node_modules/d":{"version":"4","license":"(MIT OR ISC) AND (GPL-3.0)"},
		"node_modules/c":{"version":"3"}}}`})
	deps, err := npmDependencies(path)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, d := range deps {
		scope := scopeBuildTest
		if d.Shipped {
			scope = scopeShipped
		}
		got[d.Name+"@"+d.Version] = scope + ":" + strings.Join(d.Licences, "+")
	}
	want := map[string]string{"a@1": "shipped:MIT OR GPL-3.0", "@s/b@2": "build-test:MIT+ISC", "c@3": "shipped:", "d@4": "shipped:MIT OR ISC+GPL-3.0"}
	if len(got) != len(want) {
		t.Fatalf("dependencies %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	for _, bad := range []string{"{", "{}"} {
		write(t, filepath.Dir(path), map[string]string{"package-lock.json": bad})
		if _, err := npmDependencies(path); err == nil {
			t.Errorf("lock file %q was accepted", bad)
		}
	}
	if _, err := npmDependencies(path + ".absent"); err == nil {
		t.Error("a missing lock file was accepted")
	}
}

// fixtureModule writes a module that imports dep, replaced by a local
// directory under licence, from its test alone or from its released code.
func fixtureModule(t *testing.T, licence string, shipped bool) string {
	t.Helper()
	dir := t.TempDir()
	importer := "a_test.go"
	if shipped {
		importer = "a.go"
	}
	write(t, dir, map[string]string{
		"go.mod":      "module example.com/a\n\ngo 1.27\n\nrequire example.com/dep v0.0.0\n\nreplace example.com/dep => ./dep\n",
		"doc.go":      "package a\n",
		importer:      "package a\n\nimport _ \"example.com/dep\"\n",
		"dep/go.mod":  "module example.com/dep\n\ngo 1.27\n",
		"dep/dep.go":  "package dep\n",
		"dep/LICENSE": licence,
	})
	return dir
}

func TestRunPassesAndFailsOnARealModule(t *testing.T) {
	exc := func(scope string) string {
		return "licence MIT\nexception example.com/dep | GPL-3.0 | " + scope + " | a | why | owner ruling 1\n"
	}
	for _, c := range []struct {
		name, licence, allow string
		shipped              bool
		want                 string // empty when the check passes
	}{
		{"allowed", mitText, "licence MIT", true, ""},
		{"off the list", gplText, "licence MIT", true, "example.com/dep@v0.0.0 (shipped): licence GPL-3.0"},
		{"unidentified", "All rights reserved.", "licence MIT", true, "licence UNKNOWN"},
		{"approved for shipping", gplText, exc(scopeShipped), true, ""},
		{"approved for tests, used in tests", gplText, exc(scopeBuildTest), false, ""},
		{"approved for tests, shipped", gplText, exc(scopeBuildTest), true, "(shipped): licence GPL-3.0"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := fixtureModule(t, c.licence, c.shipped)
			list := filepath.Join(t.TempDir(), "allow")
			write(t, filepath.Dir(list), map[string]string{"allow": c.allow})
			var out, errOut bytes.Buffer
			err := run([]string{"-allowlist", list, "-released", dir, "-tags", "x", dir}, &out, &errOut)
			if c.want == "" && (err != nil || !strings.Contains(out.String(), "OK: 1 resolved")) {
				t.Fatalf("run = %v, output %q %q; want OK over 1 dependency", err, out.String(), errOut.String())
			}
			if c.want != "" && (err == nil || !strings.Contains(errOut.String(), c.want)) {
				t.Fatalf("run = %v, output %q; want a finding naming %q", err, errOut.String(), c.want)
			}
		})
	}
}

// TestRunExemptsOnlyTheProjectsOwnLicence: a module of the repository that
// another of its modules resolves is no third party's, but code it bundles is.
func TestRunExemptsOnlyTheProjectsOwnLicence(t *testing.T) {
	list := filepath.Join(t.TempDir(), "allow")
	write(t, filepath.Dir(list), map[string]string{"allow": "licence MIT"})
	dir := fixtureModule(t, agplText, true)
	check := func(modules ...string) (string, error) {
		var errOut bytes.Buffer
		err := run(append([]string{"-allowlist", list}, modules...), &bytes.Buffer{}, &errOut)
		return errOut.String(), err
	}
	if out, err := check(dir, filepath.Join(dir, "dep")); err != nil {
		t.Errorf("the project's own module was refused: %v: %s", err, out)
	}
	if out, err := check(dir); err == nil || !strings.Contains(out, "example.com/dep@v0.0.0 (shipped): licence AGPL-3.0") {
		t.Errorf("a replacement that is no checked module passed: %v: %s", err, out)
	}
	write(t, dir, map[string]string{"dep/third/COPYING": gplText, "dep/third/a.go": "package third\n"})
	if err := os.Rename(filepath.Join(dir, "dep"), filepath.Join(dir, "own")); err != nil { // licencesOnce caches by directory
		t.Fatal(err)
	}
	if _, err := output(exec.Command("go", "mod", "edit", "-replace", "example.com/dep=./own"), dir); err != nil {
		t.Fatal(err)
	}
	if out, err := check(dir, filepath.Join(dir, "own")); err == nil || !strings.Contains(out, "(shipped): licence GPL-3.0 is not allowed") {
		t.Errorf("code the project's module bundles passed: %v: %s", err, out)
	}
	bare := t.TempDir()
	if _, err := withoutOwnLicence([]dependency{{Name: "a", Local: true, Source: bare}}, []string{bare}); err == nil {
		t.Error("a project module with no LICENSE was accepted")
	}
}

func TestRunRefusesBadInput(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"allow": "licence MIT",
		"scope": "licence MIT\nexception a | GPL-3.0 | build-test | t | why | owner ruling 1",
		"bad":   "nonsense",
	})
	for _, c := range []struct {
		name string
		args []string
	}{
		{"no module", []string{"-allowlist", filepath.Join(dir, "allow")}},
		{"no allowlist", []string{"-allowlist", filepath.Join(dir, "absent"), dir}},
		{"a malformed allowlist", []string{"-allowlist", filepath.Join(dir, "bad"), dir}},
		{"a directory with no module", []string{"-allowlist", filepath.Join(dir, "allow"), dir}},
		{"a build-test exception with nothing named released", []string{"-allowlist", filepath.Join(dir, "scope"), dir}},
	} {
		if err := run(c.args, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
			t.Errorf("%s: accepted", c.name)
		}
	}
}

// proxyWithDep points the go command at a module proxy that has only
// example.com/dep v1.0.0, and at an empty module cache.
func proxyWithDep(t *testing.T) {
	t.Helper()
	proxy := t.TempDir()
	var z bytes.Buffer
	w := zip.NewWriter(&z)
	for name, text := range map[string]string{"go.mod": "module example.com/dep\n", "LICENSE": mitText, "dep.go": "package dep\n"} {
		f, err := w.Create("example.com/dep@v1.0.0/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(proxy, "example.com/dep/@v"), map[string]string{
		"v1.0.0.info": `{"Version":"v1.0.0"}`,
		"v1.0.0.mod":  "module example.com/dep\n",
		"v1.0.0.zip":  z.String(),
	})
	for k, v := range map[string]string{
		"GOMODCACHE": t.TempDir(), "GOPROXY": "file://" + proxy, "GONOPROXY": "none",
		"GOPRIVATE": "", "GOSUMDB": "off", "GOFLAGS": "-modcacherw",
	} {
		t.Setenv(k, v)
	}
}

func TestDownloadFetchesWhatTheCacheLacks(t *testing.T) {
	module := t.TempDir()
	write(t, module, map[string]string{"go.mod": "module example.com/a\n\ngo 1.27\n"})
	proxyWithDep(t)
	dirs, err := download(module, []string{"example.com/dep@v1.0.0"})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := licencesIn(dirs["example.com/dep@v1.0.0"])
	if err != nil || strings.Join(ids, " ") != "MIT" {
		t.Errorf("licences of the fetched module = %q, %v; want MIT", ids, err)
	}
	if _, err := download(module, []string{"example.com/absent@v1.0.0"}); err == nil {
		t.Error("a module the proxy does not have was accepted")
	}
}

func TestZippedKeepsTheModulesWithSource(t *testing.T) {
	got := zipped("a v1 h1:x=\na v1/go.mod h1:y=\nb v2/go.mod h1:z=\n")
	if len(got) != 1 || !got["a v1"] {
		t.Errorf("zipped = %v, want a v1 alone", got)
	}
}

func TestDebLicencesReadsEachFormOfCopyrightFile(t *testing.T) {
	for _, c := range []struct{ name, text, want string }{
		{"machine-readable", "Format: x\nFiles: *\nLicense: GPL-2+ \n text\nLicense: MIT\nLicense: MIT\n", "GPL-2+|MIT"},
		{"a reference", "On Debian systems see /usr/share/common-licenses/GPL-3.\nand /usr/share/common-licenses/LGPL-2.1'.", "GPL-3|LGPL-2.1"},
		{"the text itself", mitText, "MIT"},
		{"none", "", unknownLicence},
	} {
		if got := strings.Join(debLicences(c.text), "|"); got != c.want {
			t.Errorf("%s: licences %q, want %q", c.name, got, c.want)
		}
	}
}

func TestLicenceChoicesAreIDsNamesOrOneExpression(t *testing.T) {
	for want, ids := range map[string][]string{
		`[{"license":{"id":"MIT"}},{"license":{"name":"GPL-2+"}}]`:        {"MIT", "GPL-2+"},
		`[{"license":{"name":"UNKNOWN"}}]`:                                nil,
		`[{"license":{"name":"LicenseRef-Commons-Clause"}}]`:              {"LicenseRef-Commons-Clause"},
		`[{"expression":"MIT OR GPL-3.0"}]`:                               {"MIT OR GPL-3.0"},
		`[{"expression":"(MIT OR ISC) AND 0BSD AND LicenseRef-UNKNOWN"}]`: {"MIT OR ISC", "0BSD", unknownLicence},
	} {
		got, err := json.Marshal(licenceChoices(ids))
		if err != nil || string(got) != want {
			t.Errorf("licences %q = %s, %v; want %s", ids, got, err, want)
		}
	}
}

func TestComponentsNameEachDependencyOnce(t *testing.T) {
	got := components([]dependency{
		{Ecosystem: "npm", Name: "@s/b", Version: "2"},
		{Ecosystem: "npm", Name: "@s/b", Version: "2", Shipped: true},
		{Ecosystem: "npm", Name: "@s/b", Version: "2"},
		{Ecosystem: "npm", Name: "t", Version: "1"},
		{Ecosystem: "golang", Name: standardLibrary, Version: "go1.27.5"},
		{Ecosystem: "golang", Name: "example.com/x", Version: "v2.0.0+incompatible"},
		{Ecosystem: "deb", Name: "libstdc++6", Version: "1:2+b1", Arch: "amd64", Distro: "debian-12"},
	})
	want := []string{
		"pkg:deb/debian/libstdc%2B%2B6@1%3A2%2Bb1?arch=amd64&distro=debian-12 ",
		"pkg:golang/example.com/x@v2.0.0%2Bincompatible ",
		"pkg:golang/stdlib@1.27.5 ",
		"pkg:npm/%40s/b@2 ",
		"pkg:npm/t@1 excluded",
	}
	if len(got) != len(want) {
		t.Fatalf("%d components %v, want %d", len(got), got, len(want))
	}
	for i, c := range got {
		if s := c.PURL + " " + c.Scope; s != want[i] || c.Ref != c.PURL {
			t.Errorf("component %d is %q (ref %q), want %q", i, s, c.Ref, want[i])
		}
	}
}

// tarOf writes files, and links given as "-> target", into a tar.
func tarOf(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for name, text := range files {
		h := &tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(text))}
		if to, ok := strings.CutPrefix(text, "-> "); ok {
			h.Typeflag, h.Linkname, h.Size, text = tar.TypeSymlink, to, 0, ""
		}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestGenerateReadsEachKindOfArtifact builds a real program with one
// dependency, and generates the SBOM of each form it can ship in.
func TestGenerateReadsEachKindOfArtifact(t *testing.T) {
	module, out := t.TempDir(), t.TempDir()
	proxyWithDep(t)
	write(t, module, map[string]string{
		"go.mod":            "module example.com/app\n\ngo 1.27\n\nrequire example.com/dep v1.0.0\n\nrequire example.com/sdk v0.0.1\n\nreplace example.com/sdk => ./sdk\n",
		"main.go":           "package main\n\nimport (\n\t_ \"example.com/dep\"\n\t_ \"example.com/sdk\"\n)\n\nfunc main() {}\n",
		"LICENSE":           mitText,
		"package-lock.json": `{"packages":{"":{},"node_modules/a":{"version":"1","license":"MIT"}}}`,
	})
	write(t, filepath.Join(module, "sdk"), map[string]string{"go.mod": "module example.com/sdk\n\ngo 1.27\n", "sdk.go": "package sdk\n"})
	program := filepath.Join(out, "app")
	for _, args := range [][]string{{"mod", "tidy"}, {"build", "-o", program, "."}} {
		if _, err := output(exec.Command("go", args...), module); err != nil {
			t.Fatal(err)
		}
	}
	elf, err := os.ReadFile(program)
	if err != nil {
		t.Fatal(err)
	}
	var tgz bytes.Buffer
	gz := gzip.NewWriter(&tgz)
	if _, err := gz.Write(tarOf(t, map[string]string{"top/app": string(elf), "top/README": "x"})); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	installed := func(name, status string) string {
		return "Package: " + name + "\nStatus: " + status + "\nArchitecture: amd64\nVersion: 1\nDescription: x\n Version: 9\n\n"
	}
	write(t, out, map[string]string{
		"app.tar.gz": tgz.String(),
		"app.tgz":    "packed",
		"empty.tar":  string(tarOf(t, map[string]string{"etc/passwd": "x"})),
		"image.tar": string(tarOf(t, map[string]string{
			"app/app":                      string(elf),
			"usr/bin/true":                 "\x7fELF not Go",
			"usr/lib/os-release":           "ID=debian\nVERSION_ID=\"12\"\n",
			"var/lib/dpkg/status":          installed("base", "install ok installed") + installed("child", "install ok installed") + installed("gone", "deinstall ok config-files"),
			"usr/share/doc/base/copyright": "License: GPL-2+\n",
			"usr/share/doc/child":          "-> base",
		})),
	})
	t.Chdir(module)

	const dep, std = "pkg:golang/example.com/dep@v1.0.0 MIT", "pkg:golang/stdlib BSD-3-Clause"
	const sdk = "pkg:golang/example.com/sdk@v1.2.3 MIT" // built from the tree: the release's version, not go.mod's
	for _, c := range []struct {
		kind, source, subject string
		want                  []string
	}{
		{"module", ".", "library example.com/app", []string{dep, sdk}},
		{"binary", program, "application app", []string{dep, sdk, std}},
		{"tarball", filepath.Join(out, "app.tar.gz"), "application app.tar.gz", []string{dep, sdk, std}},
		{"npm", filepath.Join(out, "app.tgz"), "library app.tgz", []string{"pkg:npm/a@1 MIT"}},
		{"image", filepath.Join(out, "image.tar"), "container go-qrdb", []string{
			"pkg:deb/debian/base@1?arch=amd64&distro=debian-12 GPL-2+",
			"pkg:deb/debian/child@1?arch=amd64&distro=debian-12 GPL-2+", dep, sdk, std,
		}},
	} {
		file := filepath.Join(out, c.kind+".cdx.json")
		args := []string{"-version", "1.2.3", "-epoch", "0", "-lock", "package-lock.json", "-image-id", "sha256:ab", c.kind, c.source, file}
		if err := generate(args, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
			t.Errorf("%s: %v", c.kind, err)
			continue
		}
		text, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var doc bom
		if err := json.Unmarshal(text, &doc); err != nil {
			t.Fatal(err)
		}
		subject := doc.Metadata.Component
		if doc.Format != "CycloneDX" || doc.SpecVersion != "1.6" || doc.Version != 1 || doc.Metadata.Timestamp != "1970-01-01T00:00:00Z" {
			t.Errorf("%s: header %+v", c.kind, doc)
		}
		if got := subject.Type + " " + subject.Name; got != c.subject || subject.Version != "1.2.3" {
			t.Errorf("%s: describes %q version %q, want %q 1.2.3", c.kind, got, subject.Version, c.subject)
		}
		if file := c.kind != "module" && c.kind != "image"; file != (len(subject.Hashes) == 1) {
			t.Errorf("%s: hashes %v", c.kind, subject.Hashes)
		}
		var got []string
		for _, d := range doc.Components {
			ref := d.PURL
			if d.Name == standardLibrary {
				ref, _, _ = strings.Cut(ref, "@")
			}
			for _, l := range d.Licenses {
				ref += " " + l.License.ID + l.License.Name
			}
			got = append(got, ref)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: components %q, want %q", c.kind, got, c.want)
		}
	}

	for name, args := range map[string][]string{
		"no version":               {"module", ".", filepath.Join(out, "x")},
		"no artifact":              {"-version", "1"},
		"an incomplete triple":     {"-version", "1", "module", "."},
		"an unknown kind":          {"-version", "1", "disk", ".", filepath.Join(out, "x")},
		"a file that is no Go":     {"-version", "1", "binary", filepath.Join(out, "app.tgz"), filepath.Join(out, "x")},
		"a tarball that is no tar": {"-version", "1", "tarball", filepath.Join(out, "app.tgz"), filepath.Join(out, "x")},
		"an image with no binary":  {"-version", "1", "image", filepath.Join(out, "empty.tar"), filepath.Join(out, "x")},
		"an absent file":           {"-version", "1", "binary", filepath.Join(out, "absent"), filepath.Join(out, "x")},
	} {
		if err := generate(args, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	info, err := buildinfo.ReadFile(program)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := linkedModules(info, map[string][]string{}); err == nil {
		t.Error("a binary linking a module the tree does not resolve was accepted")
	}
	info.Deps[0].Replace = &debug.Module{Path: "example.com/fork", Version: "v1.0.0"}
	if _, err := linkedModules(info, map[string][]string{"example.com/dep v1.0.0": {"MIT"}, "example.com/sdk v0.0.1": {"MIT"}}); err == nil {
		t.Error("a binary linking a fork in a module's place was accepted")
	}
}
