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

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/capabilitygate"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The config gate at the server's one seam (docs/run-modes/engineering.md,
// Capability gates): what callers resolve is refused when a key turns it off,
// what the node resolves for itself is not.

// offAdmin is a node whose capability report has keys turned off.
type offAdmin struct {
	mockAdminService
	keys []string
}

func (a *offAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	caps := profileWithout(a.keys...)
	return &caps, nil
}

// profileWithout is the full profile with keys turned off.
func profileWithout(keys ...string) capabilities.Capabilities {
	profile := capabilities.Get()
	for _, key := range keys {
		profile = capabilities.WithTurnedOff(profile, key)
	}
	return profile
}

// TestCapabilityGate_RegistryRefusesCallersOnly: with a key false, the
// registry every transport resolves through refuses the services that go with
// it, naming the key; the registry the node uses for itself serves them all.
func TestCapabilityGate_RegistryRefusesCallersOnly(t *testing.T) {
	for _, tc := range []struct {
		key     string
		refused []string
	}{
		{"mvcc.enabled", []string{"mvcc"}},
		{"watch.enabled", []string{"watch", "lock"}},
		{"lease.enabled", []string{"lease", "lock"}},
	} {
		for _, mode := range []struct {
			name string
			opts []ServerOption
		}{
			{"raft", nil},
			{"standalone", []ServerOption{WithStandaloneMode()}},
		} {
			t.Run(tc.key+"/"+mode.name, func(t *testing.T) {
				dbRegistry := NewDatabaseServiceRegistry("system")
				dbRegistry.Register("system", coordinationServices(t))
				srv := New(testConfig(t, false, false), nil, &offAdmin{keys: []string{tc.key}},
					append([]ServerOption{WithDatabaseServiceRegistry(dbRegistry)}, mode.opts...)...)

				for svc, err := range resolveGated(srv.nodeServiceRegistry()) {
					if err != nil {
						t.Errorf("the node's own %s is refused: %v", svc, err)
					}
				}
				off := map[string]bool{}
				for _, svc := range tc.refused {
					off[svc] = true
				}
				for svc, err := range resolveGated(srv.ServiceRegistry()) {
					if !off[svc] {
						if err != nil {
							t.Errorf("%s must stay served, got %v", svc, err)
						}
						continue
					}
					var unsupported *service.CapabilityUnsupportedError
					if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), tc.key) {
						t.Errorf("%s = %v, want *service.CapabilityUnsupportedError naming %s", svc, err, tc.key)
					}
				}
			})
		}
	}
}

// resolveGated resolves each service a config key can turn off.
func resolveGated(reg service.Registry) map[string]error {
	out := map[string]error{}
	_, out["mvcc"] = reg.MVCCService(tenantid.System, "system")
	_, out["watch"] = reg.WatchService(tenantid.System, "system")
	_, out["lease"] = reg.LeaseService(tenantid.System, "system")
	_, out["lock"] = reg.LockService(tenantid.System, "system")
	return out
}

// TestCapabilityGate_SQLiteRestoreKeepsItsWriterLock: a revision restore of a
// SQLite database holds the database's writer lock, a lock the node takes for
// itself, so it works while the lock service is off for callers.
func TestCapabilityGate_SQLiteRestoreKeepsItsWriterLock(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			gate := withCapabilityGate(capabilitygate.FromProfile(profileWithout("watch.enabled", "lease.enabled")))
			reg := scene.build(t, &isolationTenantServicer{isolation: scene.isolation}, gate).registry
			var unsupported *service.CapabilityUnsupportedError
			if _, err := reg.LockService(lockTenantA, lockTestDB); !errors.As(err, &unsupported) {
				t.Fatalf("LockService = %v, want *service.CapabilityUnsupportedError", err)
			}
			rev := newRestoreStore(t, reg, lockTenantA).restoreCommit(t, 0x11, 0x22)
			newRestoreStore(t, reg, lockTenantA).restoreCommit(t, 0x33, 0x44)
			res, err := restoreScope(t, reg, lockTenantA, "sqlite/", rev, false)
			if err != nil {
				t.Fatalf("restore: %v", err)
			}
			if res.Applied == 0 || res.Conflicted != 0 {
				t.Fatalf("restore applied %d conflicted %d, want >0 and 0", res.Applied, res.Conflicted)
			}
			newRestoreStore(t, reg, lockTenantA).assertPages(t, 0x11, 0x22)
		})
	}
}
