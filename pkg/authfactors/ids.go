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

package authfactors

import "github.com/google/uuid"

// NewEnrollmentID generates a new random enrollment identifier.
func NewEnrollmentID() string {
	return uuid.NewString()
}

// NewChallengeID generates a new random challenge session identifier.
func NewChallengeID() string {
	return uuid.NewString()
}
