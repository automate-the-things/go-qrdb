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
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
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
		{"unknown", "All rights reserved.", ""},
	} {
		if got := strings.Join(classify(c.text), " "); got != c.want {
			t.Errorf("%s: classify = %q, want %q", c.name, got, c.want)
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
	want := map[string]string{"a@1": "shipped:MIT OR GPL-3.0", "@s/b@2": "build-test:MIT+ISC", "c@3": "shipped:"}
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

func TestDownloadFetchesWhatTheCacheLacks(t *testing.T) {
	proxy, module := t.TempDir(), t.TempDir()
	write(t, module, map[string]string{"go.mod": "module example.com/a\n\ngo 1.27\n"})
	var z bytes.Buffer
	w := zip.NewWriter(&z)
	for name, text := range map[string]string{"go.mod": "module example.com/dep\n", "LICENSE": mitText} {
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
