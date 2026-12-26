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

package manifest

import (
	"fmt"
	"strings"

	"golang.org/x/mod/semver"
)

// Range is a parsed version range: comparisons that must all hold, such as
// ">=1.2.0 <2.0.0". Versions compare by SemVer precedence, so 2.0.0-alpha is
// inside "<2.0.0"; "<2.0.0-0" leaves it out. The zero Range contains nothing.
type Range struct {
	comparisons []comparison
}

type comparison struct {
	op      string
	version string // with the leading v package semver wants
}

// operators in the order they are tried: a longer one before its prefix.
var operators = []string{">=", "<=", ">", "<", "="}

// ParseRange parses a version range. Comparisons are separated by one space.
func ParseRange(s string) (Range, error) {
	var r Range
	for term := range strings.SplitSeq(s, " ") {
		c, ok := parseComparison(term)
		if !ok {
			return Range{}, fmt.Errorf("version range %q: %q is not an operator (>=, <=, >, <, =) and a SemVer version", s, term)
		}
		r.comparisons = append(r.comparisons, c)
	}
	return r, nil
}

func parseComparison(term string) (comparison, bool) {
	for _, op := range operators {
		if rest, ok := strings.CutPrefix(term, op); ok {
			v, ok := canonical(rest)
			return comparison{op: op, version: v}, ok
		}
	}
	return comparison{}, false
}

// canonical returns the version in package semver's form. It refuses a leading
// v and the short forms (1, 1.2) that package semver accepts.
func canonical(version string) (string, bool) {
	v := "v" + version
	core, _, _ := strings.Cut(v, "+")
	return v, semver.IsValid(v) && semver.Canonical(v) == core
}

// Contains reports whether the version is inside the range. A string that is
// not a SemVer version is inside no range.
func (r Range) Contains(version string) bool {
	v, ok := canonical(version)
	if !ok || len(r.comparisons) == 0 {
		return false
	}
	for _, c := range r.comparisons {
		if !c.holds(semver.Compare(v, c.version)) {
			return false
		}
	}
	return true
}

func (c comparison) holds(cmp int) bool {
	switch c.op {
	case ">=":
		return cmp >= 0
	case "<=":
		return cmp <= 0
	case ">":
		return cmp > 0
	case "<":
		return cmp < 0
	case "=":
		return cmp == 0
	}
	return false
}
