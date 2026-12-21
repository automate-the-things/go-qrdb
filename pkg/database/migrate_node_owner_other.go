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

//go:build !unix && !windows

package database

import (
	"os"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ownerOpenFlags adds nothing where the platform has no O_NOFOLLOW or
// O_NONBLOCK: readOwnerEntry's Lstat and same-file checks refuse an entry
// that is not the regular file it inspected.
const ownerOpenFlags = 0

// handleIdentity refuses where the platform reports no file identity (a
// plan9 or WebAssembly target): a migration that cannot identify its
// staging copy does not swap it.
func handleIdentity(*os.File) (seal.DirIdentity, error) {
	return seal.DirIdentity{}, errDirIdentityUnsupported
}
