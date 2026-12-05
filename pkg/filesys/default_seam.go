// Copyright (c) 2026 Jeremy Hahn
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

package filesys

// SetDefaultForTest replaces Default with fs and returns a function restoring
// the previous one.
//
// It exists for the power-loss harness (pkg/util/fsync/powerloss), which
// layers a recording FS over the operating system's so a test can see each
// sync a caller of Default makes. Only code that reads Default when it does
// its I/O sees the replacement; a value copied out of Default before the call
// keeps the FS it copied.
//
// It is not safe for concurrent use with code reading Default, and it lives in
// a non-test file because the packages that use it are not this one.
func SetDefaultForTest(fs FS) (restore func()) {
	prev := Default
	Default = fs
	return func() { Default = prev }
}
