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

package engine

// uniqueStrictMarked reads the strict mark of name under indexMu, the lock
// the apply path writes it under, so a test reading it stays race-free.
func (e *MVCCEngine) uniqueStrictMarked(name string) bool {
	e.indexMu.RLock()
	defer e.indexMu.RUnlock()
	return e.indexUniqueStrict[name]
}
