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

package restroutemethod

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// TestSet: with no function installed (pkg/auth/middleware not linked) Set
// panics rather than drop the method name; once installed it hands the route
// over and returns the function's answer.
func TestSet(t *testing.T) {
	saved := set
	t.Cleanup(func() { set = saved })

	set = nil
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Set with no function installed did not panic")
			}
		}()
		Set("routes", "GET", "/v1/x", "/a.v1.S/Get", permission.KVGet)
	}()

	Install(func(routes any, httpMethod, pattern, fullMethod string, policy permission.Permission) bool {
		return routes == "routes" && httpMethod == "GET" && pattern == "/v1/x" && fullMethod == "/a.v1.S/Get" && policy == permission.KVGet
	})
	if !Set("routes", "GET", "/v1/x", "/a.v1.S/Get", permission.KVGet) {
		t.Fatal("the installed function was not handed the route as given")
	}
	if Set("other", "GET", "/v1/x", "/a.v1.S/Get", permission.KVGet) {
		t.Fatal("Set did not return the installed function's answer")
	}
}
