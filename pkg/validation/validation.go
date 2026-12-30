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

// Package validation provides the shared, domain-neutral input validation
// framework for the stack: the Constraint vocabulary, the ErrValidation
// typed error that domain packages embed in their own error types, and
// generic sanitization helpers. Domain-specific validators (key IDs,
// backend names, and similar) live in the packages that own those domains
// and build on the primitives defined here.
package validation

import "strings"

// SanitizeForLog sanitizes a string for safe logging (prevents log injection).
// Control characters and null bytes are removed, and the result is truncated
// to 1000 bytes to prevent log flooding.
func SanitizeForLog(s string) string {
	// Remove control characters and null bytes
	s = strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return -1
		}
		return r
	}, s)

	// Limit length to prevent log flooding
	if len(s) > 1000 {
		s = s[:1000] + "...[truncated]"
	}

	return s
}
