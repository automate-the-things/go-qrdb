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

package analyzer

import (
	"go/ast"
	"go/token"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// lineDirective is one directive comment, and whether it stands on a line of
// its own.
type lineDirective struct {
	text    string
	ownLine bool
}

// directiveComments maps each line of file carrying a comment that starts
// with prefix to that comment.
//
// ownLine is decided from the source text: only whitespace may precede the
// comment on its line. A file the driver cannot read yields ownLine false,
// which fails closed — the directive then covers only its own line.
func directiveComments(pass *analysis.Pass, file *ast.File, prefix string) map[int]lineDirective {
	out := make(map[int]lineDirective)
	var src []byte
	tf := pass.Fset.File(file.Pos())
	if pass.ReadFile != nil && tf != nil {
		src, _ = pass.ReadFile(tf.Name())
	}
	for _, group := range file.Comments {
		for _, c := range group.List {
			if !strings.HasPrefix(c.Text, prefix) {
				continue
			}
			line := pass.Fset.Position(c.Slash).Line
			out[line] = lineDirective{text: c.Text, ownLine: standsAlone(src, tf, line, c.Slash)}
		}
	}
	return out
}

// standsAlone reports whether only whitespace precedes pos on its line.
func standsAlone(src []byte, tf *token.File, line int, pos token.Pos) bool {
	if src == nil || tf == nil {
		return false
	}
	start, end := tf.Offset(tf.LineStart(line)), tf.Offset(pos)
	if start < 0 || end > len(src) || start > end {
		return false
	}
	return strings.TrimLeft(string(src[start:end]), " \t") == ""
}

// directiveAt returns the directive covering a reference on line: one on that
// same line, or one on the line directly above that stands on a line of its
// own. A comment trailing a different statement on the line above belongs to
// that statement and covers nothing below it.
func directiveAt(m map[int]lineDirective, line int) (lineDirective, bool) {
	if d, ok := m[line]; ok {
		return d, true
	}
	if d, ok := m[line-1]; ok && d.ownLine {
		return d, true
	}
	return lineDirective{}, false
}
