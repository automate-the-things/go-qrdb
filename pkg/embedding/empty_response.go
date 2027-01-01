// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package embedding

// This file carries no build tag, unlike the rest of the package: pkg/service
// names EmptyResponseError in every build.

// EmptyResponseError is returned when the provider returns a response containing
// no embedding data. The error for a response that lacks a vector for some of
// the texts, or numbers its vectors wrongly, unwraps to it.
type EmptyResponseError struct{}

// Error implements the error interface.
func (e *EmptyResponseError) Error() string {
	return "embedding: provider returned empty response"
}
