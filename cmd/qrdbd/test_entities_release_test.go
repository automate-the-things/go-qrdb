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

//go:build !qrdb_bridgetest

package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/bridgetest"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// A daemon built without the test-only qrdb_bridgetest tag does not register
// the test entity, so bridge_users never hides a user's table of that name.
func TestReleaseDaemonDoesNotRegisterTheTestEntity(t *testing.T) {
	_, ok := entity.Global().Get(bridgetest.EntityType)
	require.False(t, ok)
}
