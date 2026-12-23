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
	"fmt"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
)

// unknownLicence is the licence of a dependency whose licence text is missing
// or not one classify knows. No allowlist line can allow it (parseAllowlist).
const unknownLicence = "UNKNOWN"

var (
	// licenceFile names the files that must hold a licence text.
	licenceFile = regexp.MustCompile(`(?i)^(un)?(licen[cs]es?|copying)([-_.].*)?$`)
	// notLicence names a licence file that puts no condition on the code: a
	// program or a list about licences, a logo's terms, or a commercial licence
	// offered beside the public one.
	notLicence = regexp.MustCompile(`(?i)(\.(go|js|ts|py|sh|c|h|json|ya?ml|tmpl|tpl|png|svg)|-logo|-allowlist|-commercial(\.md|\.txt)?)$`)
	// compiled names the files the go command builds.
	compiled = regexp.MustCompile(`\.(go|s|S|c|cc|cpp|h|syso)$`)
	// choice is a file's own statement that any one of its licences applies.
	choice  = regexp.MustCompile(`SPDX-License-Identifier:[ \t]*([A-Za-z0-9.-]+(?: OR [A-Za-z0-9.-]+)+)[ \t]*(?:\r?\n|$)`)
	notWord = regexp.MustCompile(`[^a-z0-9]+`)
)

// phrases maps a licence to wording only its text carries, normalised as
// normalise writes it. Any one of a licence's phrases names it.
var phrases = []struct {
	id    string
	texts []string
}{
	{"Apache-2.0", []string{"apache license version 2 0 january 2004", "licensed under the apache license version 2 0"}},
	{"MPL-2.0", []string{"mozilla public license version 2 0"}},
	{"MPL-1.1", []string{"mozilla public license version 1 1"}},
	{"AGPL-3.0", []string{"gnu affero general public license version 3 19 november 2007"}},
	{"GPL-3.0", []string{"gnu general public license version 3 29 june 2007"}},
	{"GPL-2.0", []string{"gnu general public license version 2 june 1991"}},
	{"LGPL-3.0", []string{"gnu lesser general public license version 3 29 june 2007"}},
	{"LGPL-2.1", []string{"gnu lesser general public license version 2 1 february 1999"}},
	{"LGPL-2.0", []string{"gnu library general public license version 2 june 1991"}},
	{"EPL-1.0", []string{"eclipse public license v 1 0", "eclipse public license version 1 0"}},
	{"EPL-2.0", []string{"eclipse public license v 2 0", "eclipse public license version 2 0"}},
	{"CDDL-1.0", []string{"common development and distribution license"}},
	{"BUSL-1.1", []string{"business source license"}},
	{"SSPL-1.0", []string{"server side public license"}},
	{"Elastic-2.0", []string{"elastic license"}},
	{"LicenseRef-Commons-Clause", []string{"commons clause"}},
	{"CC0-1.0", []string{"cc0 1 0 universal", "creative commons cc0"}},
	{"CC-BY-SA-4.0", []string{"attribution sharealike 4 0 international"}},
	{"CC-BY-4.0", []string{"creative commons attribution 4 0 international"}},
	{"Unlicense", []string{"free and unencumbered software released into the public domain"}},
	{"blessing", []string{"sqlite has been dedicated to the public domain", "the author disclaims copyright to this source code"}},
	{"BSL-1.0", []string{"boost software license version 1 0"}},
	{"Zlib", []string{"altered source versions must be plainly marked as such"}},
}

// normalise lower-cases text and writes every run of other characters as one
// space, so line breaks, comment marks and punctuation do not matter.
func normalise(text string) string {
	return strings.TrimSpace(notWord.ReplaceAllString(strings.ToLower(text), " "))
}

// classify returns the SPDX ids of every licence text holds, sorted. The empty
// result means it recognised none.
func classify(text string) []string {
	if m := choice.FindStringSubmatch(text); m != nil {
		return []string{m[1]}
	}
	t := normalise(text)
	var ids []string
	for _, p := range phrases {
		if slices.ContainsFunc(p.texts, func(s string) bool { return strings.Contains(t, s) }) {
			ids = append(ids, p.id)
		}
	}
	if strings.Contains(t, "permission is hereby granted free of charge to any person obtaining a copy") {
		if strings.Contains(t, "permission notice") {
			ids = append(ids, "MIT")
		} else {
			ids = append(ids, "MIT-0")
		}
	}
	if strings.Contains(t, "redistribution and use in source and binary forms") {
		switch {
		case strings.Contains(t, "all advertising materials mentioning"):
			ids = append(ids, "BSD-4-Clause")
		case strings.Contains(t, "endorse or promote products"):
			ids = append(ids, "BSD-3-Clause")
		default:
			ids = append(ids, "BSD-2-Clause")
		}
	}
	if strings.Contains(t, "distribute this software for any purpose with or without fee is hereby granted") {
		if strings.Contains(t, "permission notice appear") {
			ids = append(ids, "ISC")
		} else {
			ids = append(ids, "0BSD")
		}
	}
	// A copyleft or restricting clause in wording no phrase above matches must
	// not hide behind a permissive text in the same file. The MPL and the EPL
	// name the GNU licences as secondary licences.
	if len(ids) > 0 && !slices.ContainsFunc(ids, func(id string) bool {
		return strings.Contains(id, "GPL") || strings.HasPrefix(id, "MPL") || strings.HasPrefix(id, "EPL")
	}) && strings.Contains(t, "general public license") {
		ids = append(ids, unknownLicence)
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// licencesIn returns the licences of the Go module at dir: every licence file at
// its root, and every one below it that covers code the go command could build
// (code the module bundles). testdata is never built. A module with no licence
// file at its root, or with a licence file classify does not know, is UNKNOWN.
func licencesIn(dir string) ([]string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("open a module's source: %w", err)
	}
	defer func() { _ = root.Close() }() // read only: nothing to lose
	src := root.FS()
	found := map[string][]string{} // directory -> the licences its files name
	built := map[string]bool{}     // directory with a compiled file in it or below it
	err = fs.WalkDir(src, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return fs.SkipDir
			}
			return nil
		}
		at := path.Dir(name)
		if compiled.MatchString(d.Name()) {
			for p := at; !built[p]; p = path.Dir(p) {
				built[p] = true
				if p == "." {
					break
				}
			}
		}
		if !d.Type().IsRegular() || !licenceFile.MatchString(d.Name()) || notLicence.MatchString(d.Name()) {
			return nil
		}
		text, err := fs.ReadFile(src, name)
		if err != nil {
			return err
		}
		ids := classify(string(text))
		if len(ids) == 0 {
			ids = []string{unknownLicence}
		}
		found[at] = append(found[at], ids...)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the licences in %s: %w", dir, err)
	}
	ids := found["."]
	if len(ids) == 0 {
		ids = []string{unknownLicence}
	}
	for at, more := range found {
		if at != "." && built[at] {
			ids = append(ids, more...)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids), nil
}

// licenceCache holds licencesIn's answer per directory: the modules of this
// repository share most of their dependencies.
var licenceCache sync.Map

func licencesOnce(dir string) ([]string, error) {
	cached, _ := licenceCache.LoadOrStore(dir, sync.OnceValues(func() ([]string, error) { return licencesIn(dir) }))
	once, ok := cached.(func() ([]string, error))
	if !ok {
		return nil, fmt.Errorf("read the licences in %s: the cache holds a %T", dir, cached)
	}
	return once()
}
