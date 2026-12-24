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
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// The scopes of an exception.
const (
	scopeShipped   = "shipped"
	scopeBuildTest = "build-test"
)

// ownerRuling is the approval an exception cites.
var ownerRuling = regexp.MustCompile(`^owner ruling [0-9]+$`)

// exception is one dependency allowed under one licence off the list.
type exception struct {
	name, licence, scope string
	line                 int
	used                 bool
}

// allowlist is docs/licence-allowlist, whose header documents the format.
type allowlist struct {
	licences   map[string]bool
	exceptions []*exception
}

// parseAllowlist reads an allowlist and refuses every line it cannot read.
func parseAllowlist(text string) (*allowlist, error) {
	a := &allowlist{licences: map[string]bool{}}
	n := 0
	for line := range strings.Lines(text) {
		n++
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		kind, rest, _ := strings.Cut(line, " ")
		switch kind {
		case "licence":
			id := strings.TrimSpace(rest)
			if id == "" || strings.ContainsAny(id, " |") || id == unknownLicence {
				return nil, fmt.Errorf("line %d: %q is not one SPDX identifier", n, id)
			}
			a.licences[id] = true
		case "exception":
			e, err := parseException(rest)
			if err != nil {
				return nil, fmt.Errorf("line %d: %w", n, err)
			}
			e.line = n
			a.exceptions = append(a.exceptions, e)
		default:
			return nil, fmt.Errorf("line %d: %q is neither a licence nor an exception", n, kind)
		}
	}
	if len(a.licences) == 0 {
		return nil, errors.New("the allowlist allows no licence")
	}
	return a, nil
}

func parseException(text string) (*exception, error) {
	f := strings.Split(text, "|")
	if len(f) != 6 {
		return nil, fmt.Errorf("an exception has 6 fields, this one %d", len(f))
	}
	for i := range f {
		if f[i] = strings.TrimSpace(f[i]); f[i] == "" {
			return nil, fmt.Errorf("field %d of the exception is empty", i+1)
		}
	}
	e := &exception{name: f[0], licence: f[1], scope: f[2]}
	switch {
	case e.licence == unknownLicence:
		return nil, fmt.Errorf("%s: no exception allows a licence nobody has identified", e.name)
	case e.scope != scopeShipped && e.scope != scopeBuildTest:
		return nil, fmt.Errorf("%s: scope %q is neither %s nor %s", e.name, e.scope, scopeShipped, scopeBuildTest)
	case !ownerRuling.MatchString(f[5]):
		return nil, fmt.Errorf("%s: approval %q is not \"owner ruling <number>\"", e.name, f[5])
	}
	return e, nil
}

// buildTestExceptions reports whether any exception depends on the scope of its dependency.
func (a *allowlist) buildTestExceptions() bool {
	return slices.ContainsFunc(a.exceptions, func(e *exception) bool { return e.scope == scopeBuildTest })
}

// refused returns the licences of d the allowlist does not allow. A licence
// that is an OR passes when any of its alternatives does.
func (a *allowlist) refused(d dependency) []string {
	if len(d.Licences) == 0 {
		return []string{unknownLicence}
	}
	var bad []string
	for _, l := range d.Licences {
		if !slices.ContainsFunc(strings.Split(l, " OR "), func(id string) bool { return a.licences[id] }) && !a.excepted(d, l) {
			bad = append(bad, l)
		}
	}
	return bad
}

func (a *allowlist) excepted(d dependency, licence string) bool {
	for _, e := range a.exceptions {
		if e.name == d.Name && e.licence == licence && (e.scope == scopeShipped || !d.Shipped) {
			e.used = true
			return true
		}
	}
	return false
}

// findings checks every dependency, then reports each exception none needed.
func (a *allowlist) findings(deps []dependency) []string {
	var out []string
	for _, d := range deps {
		if bad := a.refused(d); len(bad) > 0 {
			scope := scopeBuildTest
			if d.Shipped {
				scope = scopeShipped
			}
			out = append(out, fmt.Sprintf("%s %s@%s (%s): licence %s is not allowed",
				d.Ecosystem, d.Name, d.Version, scope, strings.Join(bad, " and ")))
		}
	}
	slices.Sort(out)
	out = slices.Compact(out)
	for _, e := range a.exceptions {
		if !e.used {
			out = append(out, fmt.Sprintf("line %d: no dependency needs the exception for %s under %s; remove it", e.line, e.name, e.licence))
		}
	}
	return out
}
