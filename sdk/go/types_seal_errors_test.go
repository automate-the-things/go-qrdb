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

package sdk_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// The SDK names of the missing-volume-pool refusal are pkg/seal's own: the
// same sentinel value and the same type, so a refusal pkg/seal returns
// matches them.
func TestPoolNotConfigured_IsTheSealRefusal(t *testing.T) {
	require.Same(t, seal.ErrPoolNotConfigured, sdk.ErrPoolNotConfigured)

	cause := errors.New("volume locked")
	var err error = &seal.PoolsUnresolvedError{Pools: []string{"fast"}, Err: cause}
	var unresolved *sdk.PoolsUnresolvedError
	require.ErrorAs(t, err, &unresolved)
	require.Equal(t, []string{"fast"}, unresolved.Pools)
	require.ErrorIs(t, err, sdk.ErrPoolNotConfigured)
	require.ErrorIs(t, err, cause)
	require.NotErrorIs(t, cause, sdk.ErrPoolNotConfigured)
}
