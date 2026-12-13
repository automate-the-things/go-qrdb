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

package service

// IsOpenRangeEnd reports whether end is the open range end, a single zero
// byte: the range runs from its key to the end of the keyspace, past every
// key however long, rather than up to a bound key.
func IsOpenRangeEnd(end []byte) bool {
	return len(end) == 1 && end[0] == 0
}
