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

package raftadmin_test

import (
	"reflect"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
)

// raft.HostAdapter embeds *quicraft.Host, whose add verbs it promotes, so
// the adapter must keep satisfying the admin interface across go-quicraft
// releases (v1.0.0-rc.2 added a variadic ConfigChangeOption to the add
// verbs).
var _ raftadmin.Host = (*raftbackend.HostAdapter)(nil)

// TestHostAddVerbsAcceptConfigChangeOptions pins the add verbs to go-quicraft's
// variadic ConfigChangeOption form, so a caller can pass
// quicraft.WithBoundConfigChangeIndex through the admin interface.
func TestHostAddVerbsAcceptConfigChangeOptions(t *testing.T) {
	host := reflect.TypeFor[raftadmin.Host]()
	optType := reflect.TypeFor[[]quicraft.ConfigChangeOption]()
	for _, name := range []string{"RequestAddNodeWithIdentity", "RequestAddObserverWithIdentity"} {
		m, ok := host.MethodByName(name)
		if !ok {
			t.Fatalf("raftadmin.Host has no method %s", name)
		}
		ft := m.Type
		if !ft.IsVariadic() {
			t.Fatalf("%s is not variadic; want a trailing ...quicraft.ConfigChangeOption", name)
		}
		if got := ft.In(ft.NumIn() - 1); got != optType {
			t.Fatalf("%s last parameter = %v, want %v", name, got, optType)
		}
	}
}
