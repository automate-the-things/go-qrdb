//go:build qrdb_sql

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

package engine

import (
	"regexp"
	"strings"
)

// regionKind identifies the lexical class of a protected region found by
// scanRegions.
type regionKind int

const (
	// regionStringLiteral is a plain single-quoted string literal,
	// including any doubled '' escapes.
	regionStringLiteral regionKind = iota
	// regionEscapeStringLiteral is a PostgreSQL E'...' (or e'...') escape
	// string literal. Its region includes the leading E/e.
	regionEscapeStringLiteral
	// regionDollarQuoted is a PostgreSQL dollar-quoted string, e.g. $$...$$
	// or $tag$...$tag$.
	regionDollarQuoted
	// regionLineComment is a -- comment, running to end of line or end of
	// input.
	regionLineComment
	// regionBlockComment is a /* ... */ comment. PostgreSQL nests these,
	// so scanRegions tracks nesting depth.
	regionBlockComment
)

// region is a byte range of query, [start, end), that Translate's
// transformations must treat as opaque: a string literal, comment, or
// dollar-quoted string whose content is caller data or documentation, not
// SQL to be rewritten.
type region struct {
	kind       regionKind
	start, end int
}

// scanRegions performs a single left-to-right lexical scan of query and
// returns every protected region it contains, in order: single-quoted
// string literals (plain and E-prefixed), dollar-quoted strings, line
// comments, and block comments (which PostgreSQL allows to nest). Every
// literal-aware transformation in this package re-scans its input through
// scanRegions before rewriting anything, so a rewrite is never applied to
// text inside one of these regions. scanRegions is a lexer, not a parser:
// it recognizes these four token shapes and nothing else about SQL
// grammar.
func scanRegions(query string) []region {
	var regions []region
	n := len(query)
	i := 0
	for i < n {
		switch {
		case query[i] == '\'':
			start := i
			kind := regionStringLiteral
			if i > 0 && (query[i-1] == 'E' || query[i-1] == 'e') && (i == 1 || !isIdentChar(query[i-2])) {
				kind = regionEscapeStringLiteral
				start = i - 1
			}
			i++
			for i < n {
				if query[i] == '\'' {
					i++
					if i < n && query[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			regions = append(regions, region{kind: kind, start: start, end: i})

		case query[i] == '-' && i+1 < n && query[i+1] == '-':
			start := i
			for i < n && query[i] != '\n' {
				i++
			}
			regions = append(regions, region{kind: regionLineComment, start: start, end: i})

		case query[i] == '/' && i+1 < n && query[i+1] == '*':
			start := i
			i += 2
			depth := 1
			for i < n && depth > 0 {
				switch {
				case i+1 < n && query[i] == '/' && query[i+1] == '*':
					depth++
					i += 2
				case i+1 < n && query[i] == '*' && query[i+1] == '/':
					depth--
					i += 2
				default:
					i++
				}
			}
			regions = append(regions, region{kind: regionBlockComment, start: start, end: i})

		case query[i] == '$':
			if tag, contentStart, ok := scanDollarTag(query, i); ok {
				start := i
				closer := "$" + tag + "$"
				if p := strings.Index(query[contentStart:], closer); p >= 0 {
					i = contentStart + p + len(closer)
				} else {
					i = n
				}
				regions = append(regions, region{kind: regionDollarQuoted, start: start, end: i})
			} else {
				i++
			}

		default:
			i++
		}
	}
	return regions
}

// scanDollarTag reports whether query[i:] opens a PostgreSQL dollar-quote
// delimiter -- $$ or $tag$, where tag follows unquoted-identifier rules
// (must start with a letter or underscore) -- and, if so, returns the tag
// and the offset immediately following the opening delimiter.
func scanDollarTag(query string, i int) (tag string, contentStart int, ok bool) {
	n := len(query)
	j := i + 1
	if j < n && query[j] == '$' {
		return "", j + 1, true
	}
	if j < n && (isAlpha(query[j]) || query[j] == '_') {
		k := j
		for k < n && isIdentChar(query[k]) {
			k++
		}
		if k < n && query[k] == '$' {
			return query[j:k], k + 1, true
		}
	}
	return "", 0, false
}

// isAlpha reports whether ch is an ASCII letter.
func isAlpha(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
}

// regionContainsPos reports whether pos falls inside one of regions, which
// must be sorted by start; scanRegions returns them in scan order, which
// is already sorted.
func regionContainsPos(regions []region, pos int) bool {
	for _, r := range regions {
		if r.start > pos {
			break
		}
		if pos < r.end {
			return true
		}
	}
	return false
}

// applyOutsideRegions runs re against query and rewrites every match using
// template -- interpreted the same way as (*regexp.Regexp).Expand, so $1,
// $2, and so on refer to re's capture groups -- unless the match starts
// inside a protected region (see scanRegions). A match that starts inside
// a protected region is left byte-for-byte untouched, so a string
// literal, comment, or dollar-quoted string whose content merely contains
// re's trigger text is never rewritten.
func applyOutsideRegions(query string, re *regexp.Regexp, template string) string {
	matches := re.FindAllStringSubmatchIndex(query, -1)
	if matches == nil {
		return query
	}

	regions := scanRegions(query)

	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, m := range matches {
		start, end := m[0], m[1]
		if regionContainsPos(regions, start) {
			continue
		}
		b.WriteString(query[last:start])
		b.Write(re.ExpandString(nil, template, query, m))
		last = end
	}
	b.WriteString(query[last:])
	return b.String()
}

// findOutsideRegions returns the [start, end) match indices of the first
// match of re in query that starts outside a protected region (see
// scanRegions), or nil if re has no such match. It exists for detection
// only -- locating a keyword such as ON CONFLICT or RETURNING -- without
// being fooled by a string literal, comment, or dollar-quoted string that
// merely contains the same text.
func findOutsideRegions(query string, re *regexp.Regexp) []int {
	matches := re.FindAllStringIndex(query, -1)
	if matches == nil {
		return nil
	}

	regions := scanRegions(query)
	for _, m := range matches {
		if !regionContainsPos(regions, m[0]) {
			return m
		}
	}
	return nil
}

// MatchesOutsideLiterals reports whether re matches query anywhere outside a
// string literal, comment or dollar-quoted string (see scanRegions). It is
// the literal-aware form of re.MatchString for callers outside this package
// that must not be fooled by text quoted inside the statement -- a "$1"
// inside 'costs $1' is not a bind parameter.
func MatchesOutsideLiterals(query string, re *regexp.Regexp) bool {
	return findOutsideRegions(query, re) != nil
}

// applyEscapeStrings rewrites every PostgreSQL E'...' (or e'...') escape
// string literal into a plain '...' literal by dropping the leading E.
// The literal's content, including any doubled-apostrophe escapes, is
// copied through unchanged. A plain string literal, comment, or
// dollar-quoted string is left untouched even if it happens to contain
// the text E'...'.
func applyEscapeStrings(query string) string {
	regions := scanRegions(query)

	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, r := range regions {
		if r.kind != regionEscapeStringLiteral {
			continue
		}
		b.WriteString(query[last:r.start])
		b.WriteString(query[r.start+1 : r.end]) // drop the leading E/e
		last = r.end
	}
	b.WriteString(query[last:])
	return b.String()
}

// escapeBackslashesInStringLiterals doubles every backslash inside each plain
// single-quoted string literal, and leaves every other byte of query alone.
//
// # Why
//
// The two dialects disagree about what a backslash means inside '...'.
// PostgreSQL, with standard_conforming_strings on (the default since 9.1),
// treats it as an ordinary character: 'C:\temp' is eight characters and the
// only escape is a doubled quote. MySQL -- and therefore go-mysql-server's
// vitess-derived lexer, which does not honour the NO_BACKSLASH_ESCAPES
// sql_mode -- treats it as an escape introducer: '\t' is a tab, '\b' is a
// backspace, and '\” is a quote that does NOT close the literal.
//
// Handing PostgreSQL literal text to that lexer unchanged is therefore not a
// dialect nicety but silent corruption: a Windows path 'C:\temp' arrives as
// "C:<tab>emp", and a value ending in a backslash swallows the closing quote
// and consumes whatever follows as literal content. Doubling each backslash
// makes the MySQL lexer reproduce exactly the bytes PostgreSQL's rules
// specify.
//
// It is also what makes advertising standard_conforming_strings=on honest.
// The parameter is a promise about escaping, and clients act on it: pgx
// refuses to run simple-protocol queries without it, and having seen it,
// escapes an interpolated value by doubling quotes alone. Under the MySQL
// reading, a value ending in a backslash would then escape the quote pgx
// placed after it and let the rest of the statement be read as SQL -- an
// injection. This rewrite is what makes the promise true.
//
// E'...' literals are deliberately excluded. PostgreSQL's escape-string
// syntax processes backslash escapes exactly as MySQL does, so its text is
// already in the target dialect; applyEscapeStrings converts those to plain
// literals afterwards, which is why this must run BEFORE it, while the two
// kinds are still distinguishable. Dollar-quoted strings are excluded for
// the opposite reason: they have no escape processing at all in either
// dialect, and go-mysql-server does not accept them regardless.
func escapeBackslashesInStringLiterals(query string) string {
	if !strings.ContainsRune(query, '\\') {
		return query
	}

	regions := scanRegions(query)

	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, r := range regions {
		if r.kind != regionStringLiteral {
			continue
		}
		literal := query[r.start:r.end]
		if !strings.ContainsRune(literal, '\\') {
			continue
		}
		b.WriteString(query[last:r.start])
		b.WriteString(strings.ReplaceAll(literal, `\`, `\\`))
		last = r.end
	}
	b.WriteString(query[last:])
	return b.String()
}

// castMaskByte is the sentinel byte maskForCast substitutes for protected
// content. It is a non-printable control byte, so it can never satisfy
// castRe's quote, backtick, identifier, digit, or placeholder
// alternatives.
const castMaskByte = 0x01

// maskForCast returns a same-length copy of query in which every
// protected region's content is replaced by castMaskByte, with one
// exception: a plain string literal's own opening and closing quote
// characters are left in place. That exception lets castRe's own
// string-literal alternative still recognize a literal used directly as a
// cast target (e.g. '2024-01-01'::date) at its true, correctly-escaped
// boundary, while the masked interior guarantees no other alternative in
// castRe can match text that merely appears inside the literal's value.
func maskForCast(query string, regions []region) []byte {
	buf := []byte(query)
	for _, r := range regions {
		if r.kind == regionStringLiteral {
			for i := r.start + 1; i < r.end-1; i++ {
				buf[i] = castMaskByte
			}
			continue
		}
		for i := r.start; i < r.end; i++ {
			buf[i] = castMaskByte
		}
	}
	return buf
}

// applyCast rewrites PostgreSQL value::type cast syntax into
// CAST(value AS type). It matches castRe against the masked view built by
// maskForCast rather than query itself, so a cast-shaped substring that
// merely appears inside a string literal, comment, or dollar-quoted
// string can never match; every replacement it does produce is expanded
// from the real, unmasked query text.
func applyCast(query string) string {
	regions := scanRegions(query)
	masked := string(maskForCast(query, regions))

	matches := castRe.FindAllStringSubmatchIndex(masked, -1)
	if matches == nil {
		return query
	}

	var b strings.Builder
	b.Grow(len(query))
	last := 0
	for _, m := range matches {
		start, end := m[0], m[1]
		b.WriteString(query[last:start])
		b.Write(castRe.ExpandString(nil, "CAST($1 AS $2)", query, m))
		last = end
	}
	b.WriteString(query[last:])
	return b.String()
}
