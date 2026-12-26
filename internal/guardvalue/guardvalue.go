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

// Package guardvalue holds the comparison a kvstore.Guard's Value makes with
// the bytes stored at its key.
package guardvalue

import "bytes"

// Holds reports whether a stored value satisfies a guard's expectation:
// absent when expected is nil, otherwise present and byte-equal. A nil
// current means the key is absent. A present key holding an empty value is
// not absent, and an absent key never equals a non-nil empty expectation.
func Holds(expected, current []byte) bool {
	if expected == nil {
		return current == nil
	}
	return current != nil && bytes.Equal(current, expected)
}
