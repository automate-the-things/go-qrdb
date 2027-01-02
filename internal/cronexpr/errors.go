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

package cronexpr

import "strconv"

// SyntaxError reports an expression that is not five valid crontab fields.
type SyntaxError struct {
	// Expr is the expression as it was given.
	Expr string
	// Reason says what is wrong with it.
	Reason string
	// Err is the parser's refusal, if the parser is what refused.
	Err error
}

// Error implements error.
func (e *SyntaxError) Error() string {
	msg := "cronexpr: " + strconv.Quote(e.Expr) + ": " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the parser's refusal.
func (e *SyntaxError) Unwrap() error { return e.Err }

// NeverDueError reports an expression of five valid fields that match no day,
// such as 30 February.
type NeverDueError struct {
	// Expr is the expression as it was given.
	Expr string
}

// Error implements error.
func (e *NeverDueError) Error() string {
	return "cronexpr: " + strconv.Quote(e.Expr) + ": never comes due"
}
