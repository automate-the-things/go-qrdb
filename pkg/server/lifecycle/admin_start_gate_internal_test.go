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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

type openGate struct{}

func (openGate) PauseShards(context.Context) error         { return nil }
func (openGate) BeginShardStart() (done func(), err error) { return func() {}, nil }

// hashingHost is an AdminHost that hashes its state machines and admits
// replicas, the optional interfaces the admin service reads off its host.
type hashingHost struct {
	service.AdminHost
}

var errRefusedAddr = errors.New("refused")

func (hashingHost) StateMachineHash(uint64) (uint64, uint64, bool, error) { return 42, 7, true, nil }
func (hashingHost) AdmitReplica(uint64, string) error                     { return errRefusedAddr }

// TestSealGatedAdminHost_KeepsTheHostsOptionalInterfaces wraps a host that
// hashes and admits: the gated host still does both, so ReplicaStates and
// a replica add see the same host the admin service saw unwrapped.
func TestSealGatedAdminHost_KeepsTheHostsOptionalInterfaces(t *testing.T) {
	got := sealGatedAdminHost(hashingHost{}, openGate{})
	if _, ok := got.(*gatedHashingAdminHost); !ok {
		t.Fatalf("sealGatedAdminHost = %T, want the gated hashing host", got)
	}
	hasher, ok := got.(service.StateMachineHasher)
	if !ok {
		t.Fatal("the gated host lost the StateMachineHasher")
	}
	if hash, applied, supported, err := hasher.StateMachineHash(1); hash != 42 || applied != 7 || !supported || err != nil {
		t.Fatalf("StateMachineHash = %d, %d, %v, %v", hash, applied, supported, err)
	}
	admitter, ok := got.(service.ReplicaAdmitter)
	if !ok || !errors.Is(admitter.AdmitReplica(1, "x"), errRefusedAddr) {
		t.Fatal("the gated host does not forward AdmitReplica")
	}
}

// TestSealGatedAdminHost_NoGateKeepsTheHost leaves a host without a seal
// gate (a standalone node) unwrapped.
func TestSealGatedAdminHost_NoGateKeepsTheHost(t *testing.T) {
	host := hashingHost{}
	if got := sealGatedAdminHost(host, nil); got != service.AdminHost(host) {
		t.Fatalf("sealGatedAdminHost without a gate = %T, want the host itself", got)
	}
}
