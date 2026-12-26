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

package capabilitygate_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/capabilitygate"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// profileWith is the profile of a node configured with the three gates. It is
// built by the configuration, so the keys the gate reads are the ones the
// configuration marks.
func profileWith(mvcc, watch, lease *bool) capabilities.Capabilities {
	cfg := config.DefaultConfig()
	cfg.MVCC.Enabled = mvcc
	cfg.Watch.Enabled = watch
	cfg.Lease.Enabled = lease
	return cfg.EffectiveCapabilities()
}

func off() *bool { return config.BoolPtr(false) }

// The served services: distinct non-nil values whose calls panic, so a refusal
// that reached the engine cannot pass.
type (
	mvccSvc  struct{ service.MVCCKVServicer }
	watchSvc struct{ service.WatchServicer }
	leaseSvc struct{ service.LeaseServicer }
	lockSvc  struct{ service.LockServicer }
)

func TestGate_RefusesExactlyWhatIsTurnedOff(t *testing.T) {
	tests := []struct {
		name             string
		mvcc, watch, lse *bool
		refused          map[string][]string // service -> keys its refusal names
	}{
		{name: "nothing set", refused: map[string][]string{}},
		{name: "all set true", mvcc: config.BoolPtr(true), watch: config.BoolPtr(true), lse: config.BoolPtr(true), refused: map[string][]string{}},
		{name: "mvcc", mvcc: off(), refused: map[string][]string{"mvcc": {"mvcc.enabled"}}},
		{name: "watch", watch: off(), refused: map[string][]string{"watch": {"watch.enabled"}, "lock": {"watch.enabled"}}},
		{name: "lease", lse: off(), refused: map[string][]string{"lease": {"lease.enabled"}, "lock": {"lease.enabled"}}},
		{name: "all off", mvcc: off(), watch: off(), lse: off(), refused: map[string][]string{
			"mvcc": {"mvcc.enabled"}, "watch": {"watch.enabled"}, "lease": {"lease.enabled"}, "lock": {"lease.enabled", "watch.enabled"},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate := capabilitygate.FromProfile(profileWith(tt.mvcc, tt.watch, tt.lse))
			for svc, got := range map[string]error{
				"mvcc": gate.MVCCRefusal(), "watch": gate.WatchRefusal(), "lease": gate.LeaseRefusal(), "lock": gate.LockRefusal(),
			} {
				keys, refused := tt.refused[svc]
				if !refused {
					if got != nil {
						t.Errorf("%s is refused: %v", svc, got)
					}
					continue
				}
				var unsupported *service.CapabilityUnsupportedError
				if !errors.As(got, &unsupported) {
					t.Errorf("%s refusal = %v, want *service.CapabilityUnsupportedError", svc, got)
					continue
				}
				for _, key := range []string{"mvcc.enabled", "watch.enabled", "lease.enabled"} {
					want := false
					for _, k := range keys {
						want = want || k == key
					}
					if named := strings.Contains(got.Error(), key); named != want {
						t.Errorf("%s refusal %q names %s = %v, want %v", svc, got, key, named, want)
					}
				}
			}
			for svc, wrapped := range map[string]bool{
				"mvcc":  gate.MVCC(mvccSvc{}) != service.MVCCKVServicer(mvccSvc{}),
				"watch": gate.Watch(watchSvc{}) != service.WatchServicer(watchSvc{}),
				"lease": gate.Lease(leaseSvc{}) != service.LeaseServicer(leaseSvc{}),
				"lock":  gate.Lock(lockSvc{}) != service.LockServicer(lockSvc{}),
			} {
				if _, refused := tt.refused[svc]; wrapped != refused {
					t.Errorf("%s service replaced = %v, want %v", svc, wrapped, refused)
				}
			}
		})
	}
}

// TestGate_EveryMethodRefuses calls every method of each refusing service,
// found by reflection, so a method that returned a zero answer with no error
// would be caught.
func TestGate_EveryMethodRefuses(t *testing.T) {
	gate := capabilitygate.FromProfile(profileWith(off(), off(), off()))
	for name, tt := range map[string]struct {
		svc  any
		want error
	}{
		"mvcc":  {gate.MVCC(mvccSvc{}), gate.MVCCRefusal()},
		"watch": {gate.Watch(watchSvc{}), gate.WatchRefusal()},
		"lease": {gate.Lease(leaseSvc{}), gate.LeaseRefusal()},
		"lock":  {gate.Lock(lockSvc{}), gate.LockRefusal()},
	} {
		v := reflect.ValueOf(tt.svc)
		if v.NumMethod() == 0 {
			t.Fatalf("%s: no methods to call", name)
		}
		for i := range v.NumMethod() {
			m := v.Method(i)
			args := []reflect.Value{reflect.ValueOf(context.Background())}
			fixed := m.Type().NumIn()
			if m.Type().IsVariadic() {
				fixed--
			}
			for j := 1; j < fixed; j++ {
				args = append(args, reflect.Zero(m.Type().In(j)))
			}
			out := m.Call(args)
			if got, _ := out[len(out)-1].Interface().(error); !errors.Is(got, tt.want) {
				t.Errorf("%s.%s returned %v, want %v", name, v.Type().Method(i).Name, got, tt.want)
			}
		}
	}
}

func TestGate_NilServiceStaysNil(t *testing.T) {
	gate := capabilitygate.FromProfile(profileWith(off(), off(), off()))
	if gate.MVCC(nil) != nil || gate.Watch(nil) != nil || gate.Lease(nil) != nil || gate.Lock(nil) != nil {
		t.Error("a service the node was built without must stay nil")
	}
}

func TestNodeLock_ReachesTheServiceBehindTheGate(t *testing.T) {
	inner := lockSvc{}
	gate := capabilitygate.FromProfile(profileWith(nil, off(), nil))
	if got := capabilitygate.NodeLock(gate.Lock(inner)); got != service.LockServicer(inner) {
		t.Errorf("NodeLock(gated) = %T, want the service behind the gate", got)
	}
	if got := capabilitygate.NodeLock(inner); got != service.LockServicer(inner) {
		t.Errorf("NodeLock(served) = %T, want it unchanged", got)
	}
}

// adminStub reports caps, or fails with err.
type adminStub struct {
	service.AdminServicer
	caps *capabilities.Capabilities
	err  error
}

func (a adminStub) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return a.caps, a.err
}

func TestForNode_ReadsTheNodesReport(t *testing.T) {
	caps := profileWith(nil, off(), nil)
	if err := capabilitygate.ForNode(context.Background(), adminStub{caps: &caps}).WatchRefusal(); err == nil {
		t.Error("watch is served, want the refusal the node's report marks")
	}
	for name, admin := range map[string]service.AdminServicer{
		"no admin service": nil,
		"failing report":   adminStub{err: errors.New("no report")},
		"empty report":     adminStub{},
	} {
		t.Run(name, func(t *testing.T) {
			restore := capabilities.Get()
			t.Cleanup(func() { capabilities.Seal(restore) })
			capabilities.Seal(caps)
			if err := capabilitygate.ForNode(context.Background(), admin).WatchRefusal(); err == nil {
				t.Error("watch is served, want the refusal of the sealed profile")
			}
		})
	}
}
