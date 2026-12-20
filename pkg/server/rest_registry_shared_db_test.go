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

package server

import "testing"

// TestRESTRegistry_SharedDatabaseNames: the registry names the default SQL
// database it serves every tenant, so a tenant export reads it; without a
// SQL surface it names none.
func TestRESTRegistry_SharedDatabaseNames(t *testing.T) {
	r := &restServiceRegistry{}
	if got := r.SharedDatabaseNames(); len(got) != 0 {
		t.Fatalf("SharedDatabaseNames without SQL = %v, want none", got)
	}
	WithSharedSQLDefaultDatabase("qrdb")(r)
	if got := r.SharedDatabaseNames(); len(got) != 1 || got[0] != "qrdb" {
		t.Fatalf("SharedDatabaseNames = %v, want [qrdb]", got)
	}
}
