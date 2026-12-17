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

package main

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
)

// testUserIDGen is the user id generator a test hands bootstrapUserRoleStores,
// built the way runStart builds the process's one generator, for replica 1.
func testUserIDGen(t testing.TB) dao.IDGenerator {
	t.Helper()
	gen, err := newNodeUserIDGenerator(1)
	if err != nil {
		t.Fatalf("newNodeUserIDGenerator(1): %v", err)
	}
	return gen
}
