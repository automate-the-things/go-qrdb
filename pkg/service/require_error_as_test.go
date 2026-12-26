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

package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// requireErrorAs asserts that err's chain carries a T and returns it.
//
// It is the assertion the vector tests make about the service's typed error
// vocabulary (go-qrdb#331): the TYPE is the contract every transport
// classifies, so it is what a test pins — never a code field or a message.
// Untagged, because callers in every build-tag variant use it.
func requireErrorAs[T error](t *testing.T, err error) T {
	t.Helper()
	var target T
	require.ErrorAs(t, err, &target)
	return target
}
