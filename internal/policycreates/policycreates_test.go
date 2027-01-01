// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package policycreates

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNext(t *testing.T) {
	first, err := Next(nil)
	require.NoError(t, err)
	require.Equal(t, "1", string(first))

	second, err := Next(first)
	require.NoError(t, err)
	require.Equal(t, "2", string(second))

	carried, err := Next([]byte("9"))
	require.NoError(t, err)
	require.Equal(t, "10", string(carried))
}

func TestNext_StoredValueIsNotACount(t *testing.T) {
	for _, stored := range []string{"", "x", "-1", "1 ", "18446744073709551616"} {
		_, err := Next([]byte(stored))
		require.Error(t, err, "stored %q", stored)
	}
}
