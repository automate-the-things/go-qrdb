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

package bridgetest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

func TestRegistration_IsAccepted(t *testing.T) {
	r := entity.NewRegistry()
	require.NoError(t, r.Register(Registration()))
	reg, ok := r.Get("bridge_users")
	require.True(t, ok)
	require.Empty(t, reg.Database, "every database serves the test entity")
	require.IsType(t, &User{}, reg.NewFunc())
}

func TestRegistration_RoundTrip(t *testing.T) {
	reg := Registration()
	for _, want := range []*User{
		{},
		{ID: 42, Name: "Alice", Email: "alice@example.com", Age: 30, Score: 9.5},
	} {
		data, err := reg.MarshalFunc(want)
		require.NoError(t, err)
		got, err := reg.UnmarshalFunc(data)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestRegistration_UnmarshalJSONNames(t *testing.T) {
	got, err := Registration().UnmarshalFunc([]byte(`{"id":7,"name":"Bob","email":"b@c.com","age":30,"score":8.2}`))
	require.NoError(t, err)
	require.Equal(t, &User{ID: 7, Name: "Bob", Email: "b@c.com", Age: 30, Score: 8.2}, got)
}

func TestRegistration_UnmarshalInvalidJSON(t *testing.T) {
	_, err := Registration().UnmarshalFunc([]byte("not-json"))
	require.Error(t, err)
}
