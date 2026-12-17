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
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/useridgen"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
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

var errStopAtBuildServices = errors.New("test: stop at BuildServices")

// TestRunStart_WiresReplicaIDIntoBuildServices: on a replica other than 1 the
// lifecycle.Infra runStart hands BuildServices carries the configured replica
// id, so BuildServices' user stores take the process's generator for that
// replica, the one the bootstrap stores draw from. Left zero, it resolved to
// replica 1's generator, and two daemons' stores could issue one id in the
// same millisecond (go-qrdb#2628).
func TestRunStart_WiresReplicaIDIntoBuildServices(t *testing.T) {
	const replica = 2
	var got *lifecycle.Infra
	orig := buildNodeServices
	buildNodeServices = func(_ context.Context, infra lifecycle.Infra) (*lifecycle.Node, error) {
		got = &infra
		return nil, errStopAtBuildServices
	}
	t.Cleanup(func() { buildNodeServices = orig })

	f := standaloneStartFlags(t.TempDir(), daemonPorts{}, "memory")
	f.replicaID = replica
	if err := runStart(f); !errors.Is(err, errStopAtBuildServices) {
		t.Fatalf("runStart = %v; want it to reach BuildServices", err)
	}
	if got == nil {
		t.Fatal("BuildServices was not called")
	}
	if got.ReplicaID != replica {
		t.Fatalf("Infra.ReplicaID = %d, want %d", got.ReplicaID, replica)
	}
	want, err := newNodeUserIDGenerator(replica)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := useridgen.For(got.ReplicaID)
	if err != nil {
		t.Fatal(err)
	}
	if gen != want {
		t.Fatal("BuildServices' user id generator is not the bootstrap stores' one")
	}
}

// TestRunStart_RefusesAnOutOfRangeReplicaIDBeforeTheDataPlane: a replica id
// above the Snowflake node range (1023) cannot seed the user id generator. The
// start is refused before the data plane opens, so nothing is left holding the
// data directory or a listener for an in-process retry: the data directory
// stays empty and BuildServices is never reached (go-qrdb#2628).
func TestRunStart_RefusesAnOutOfRangeReplicaIDBeforeTheDataPlane(t *testing.T) {
	called := false
	orig := buildNodeServices
	buildNodeServices = func(context.Context, lifecycle.Infra) (*lifecycle.Node, error) {
		called = true
		return nil, errStopAtBuildServices
	}
	t.Cleanup(func() { buildNodeServices = orig })

	dir := t.TempDir()
	f := standaloneStartFlags(dir, daemonPorts{}, "")
	f.replicaID = 1024
	err := runStart(f)
	var abe *AuthBootstrapError
	if !errors.As(err, &abe) || abe.Step != "user id generator" {
		t.Fatalf("runStart = %v; want the user id generator's *AuthBootstrapError", err)
	}
	if called {
		t.Fatal("BuildServices reached with an out-of-range replica id")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused start wrote %d entries into the data directory (first %q)", len(entries), entries[0].Name())
	}
}
