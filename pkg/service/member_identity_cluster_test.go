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

import (
	"context"
	"slices"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

func TestClusterMemberIdentities(t *testing.T) {
	ctx := context.Background()

	got, err := ClusterMemberIdentities(ctx, clusteredMockHost())
	if err != nil {
		t.Fatalf("ClusterMemberIdentities = %v", err)
	}
	slices.Sort(got)
	if want := []string{identityOne, identityTwo}; !slices.Equal(got, want) {
		t.Fatalf("ClusterMemberIdentities = %v, want %v", got, want)
	}

	// An observer holds data and counts; a witness holds none and a member
	// with no committed identity carries none, so neither counts.
	h := clusteredMockHost()
	h.memberships[shard.ShardKV] = &quicraft.Membership{
		Nodes:      map[uint64]string{1: "one.example:1", 3: "three.example:1"},
		Observers:  map[uint64]string{2: "two.example:1"},
		Witnesses:  map[uint64]string{4: "four.example:1"},
		Identities: map[uint64]string{1: identityOne, 2: identityTwo, 4: identityNewNode},
	}
	got, err = ClusterMemberIdentities(ctx, h)
	if err != nil {
		t.Fatalf("ClusterMemberIdentities = %v", err)
	}
	slices.Sort(got)
	if want := []string{identityOne, identityTwo}; !slices.Equal(got, want) {
		t.Fatalf("ClusterMemberIdentities = %v, want %v", got, want)
	}

	// A host without a transport commits no identities.
	h = clusteredMockHost()
	h.nodeIdentity = ""
	if got, err = ClusterMemberIdentities(ctx, h); err != nil || len(got) != 0 {
		t.Fatalf("ClusterMemberIdentities without a transport = %v, %v; want none", got, err)
	}
}
