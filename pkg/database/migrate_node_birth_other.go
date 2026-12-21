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

//go:build unix && !linux && !darwin && !freebsd && !netbsd

package database

import (
	"fmt"
	"os"
)

// birthTime refuses where the identity is read without a creation time: on
// these platforms device and inode alone do not tell a reused inode from
// the directory a journal identified, so a migration does not trust them.
func birthTime(*os.File) (int64, error) {
	return 0, fmt.Errorf("%w: the platform reports no creation time, so a reused inode cannot be told from the directory it identified", errDirIdentityUnsupported)
}
