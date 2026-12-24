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

//go:build qrdb_mysql

package mysql

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

// ---------------------------------------------------------------------------
// ServerStartError
// ---------------------------------------------------------------------------

func TestServerStartError(t *testing.T) {
	cause := errors.New("bind: address already in use")
	err := &ServerStartError{Err: cause}

	assert.Equal(t, "sql/mysql: server start failed: bind: address already in use", err.Error())
	assert.Equal(t, cause, err.Unwrap())
}

func TestServerStartError_NilErr(t *testing.T) {
	err := &ServerStartError{}

	assert.Equal(t, "sql/mysql: server start failed", err.Error())
	assert.Nil(t, err.Unwrap())
}

// ---------------------------------------------------------------------------
// AuthenticationError
// ---------------------------------------------------------------------------

func TestAuthenticationError(t *testing.T) {
	cause := errors.New("no peer certificate")
	err := &AuthenticationError{Err: cause}

	assert.Equal(t, "sql/mysql: authentication failed: no peer certificate", err.Error())
	assert.Equal(t, cause, err.Unwrap())
}

func TestAuthenticationError_NilErr(t *testing.T) {
	err := &AuthenticationError{}

	assert.Equal(t, "sql/mysql: authentication failed", err.Error())
	assert.Nil(t, err.Unwrap())
}
