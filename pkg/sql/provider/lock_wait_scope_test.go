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

package provider

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// innodb_lock_wait_timeout is a session setting only. The engine's global
// variables are process-wide -- shared by every tenant on the node -- so a
// GLOBAL scope would let one tenant change every other tenant's default.
func TestLockWaitTimeout_GlobalScopeIsRefused(t *testing.T) {
	h := newLockHarness(t)
	c := h.conn(t)
	_, err := c.exec("SET GLOBAL innodb_lock_wait_timeout = 5")
	require.Error(t, err)

	fresh := h.conn(t)
	rows := fresh.must("SELECT @@innodb_lock_wait_timeout")
	require.Len(t, rows, 1)
	assert.EqualValues(t, DefaultLockWaitTimeoutSeconds, rows[0][0])

	// The session form still works.
	c.must("SET SESSION innodb_lock_wait_timeout = 7")
	assert.EqualValues(t, 7, c.must("SELECT @@innodb_lock_wait_timeout")[0][0])
	assert.EqualValues(t, DefaultLockWaitTimeoutSeconds, fresh.must("SELECT @@innodb_lock_wait_timeout")[0][0])
}
