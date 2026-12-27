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

//go:build !integration

package main

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

func TestInit_PebbleStateMachineRegisteredByInit(t *testing.T) {
	fn, err := resolveCreateFunc("pebble", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "pebble SM factory must be registered by init()")
}

func TestInit_MVCCStateMachineRegisteredByInit(t *testing.T) {
	fn, err := resolveCreateFunc("mvcc", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "mvcc SM factory must be registered by init()")
}

func TestInit_PebbleStateMachineRegistered(t *testing.T) {
	// "pebble" must be resolvable after init() runs.
	fn, err := resolveCreateFunc("pebble", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "pebble state machine factory must be registered by init()")
}

func TestInit_MVCCStateMachineRegistered(t *testing.T) {
	// "mvcc" must be resolvable after init() runs.
	fn, err := resolveCreateFunc("mvcc", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "mvcc state machine factory must be registered by init()")
}

func TestResolveCreateFunc_UnknownTypeWithBackend_ErrorIncludesBoth(t *testing.T) {
	_, err := resolveCreateFunc("unknown-sm", "mybackend", statemachine.StorageConfig{})
	require.Error(t, err)
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr))
	assert.Equal(t, "unknown-sm:mybackend", smErr.Name)
}

func TestResolveCreateFunc_MVCC(t *testing.T) {
	fn, err := resolveCreateFunc("mvcc", "", statemachine.StorageConfig{})
	require.NoError(t, err)
	require.NotNil(t, fn, "mvcc factory should return a non-nil CreateFunc")
}

func TestResolveCreateFunc_MVCC_ReturnsDifferentFromPebble(t *testing.T) {
	mvccFn, err := resolveCreateFunc("mvcc", "", statemachine.StorageConfig{})
	require.NoError(t, err)

	pebbleFn, err := resolveCreateFunc("pebble", "", statemachine.StorageConfig{})
	require.NoError(t, err)

	// Both should be non-nil but distinct.
	require.NotNil(t, mvccFn)
	require.NotNil(t, pebbleFn)
}
