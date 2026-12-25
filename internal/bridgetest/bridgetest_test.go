// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
