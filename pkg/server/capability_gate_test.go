// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/capabilitygate"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The config gate at the server's one seam (docs/run-modes/engineering.md,
// Capability gates): what callers resolve is refused when a key turns it off,
// what the node resolves for itself is not.

// configWithout is testConfig with keys set to false.
func configWithout(t *testing.T, keys ...string) *config.Config {
	t.Helper()
	cfg := testConfig(t, false, false)
	for _, key := range keys {
		switch key {
		case "mvcc.enabled":
			cfg.MVCC.Enabled = config.BoolPtr(false)
		case "watch.enabled":
			cfg.Watch.Enabled = config.BoolPtr(false)
		case "lease.enabled":
			cfg.Lease.Enabled = config.BoolPtr(false)
		default:
			t.Fatalf("no such capability key: %s", key)
		}
	}
	return cfg
}

// reportingAdmin answers the capability report with caps or err.
type reportingAdmin struct {
	mockAdminService
	caps *capabilities.Capabilities
	err  error
}

func (a *reportingAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return a.caps, a.err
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
				srv := New(configWithout(t, tc.key), nil, nil,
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

// TestCapabilityGate_FollowsTheNodesConfig: what a node serves is what its own
// configuration says. An admin service that is absent, that fails, or that a
// caller put in place of the node's own, and whose report has no key turned
// off, turns nothing back on.
func TestCapabilityGate_FollowsTheNodesConfig(t *testing.T) {
	full := capabilities.Get()
	for name, tc := range map[string]struct {
		admin service.AdminServicer
		opts  []ServerOption
	}{
		"no admin service":       {},
		"failing admin service":  {admin: &reportingAdmin{err: errors.New("no report")}},
		"empty report":           {admin: &reportingAdmin{}},
		"replaced admin service": {admin: &reportingAdmin{}, opts: []ServerOption{WithAdminService(&reportingAdmin{caps: &full})}},
	} {
		t.Run(name, func(t *testing.T) {
			dbRegistry := NewDatabaseServiceRegistry("system")
			dbRegistry.Register("system", coordinationServices(t))
			srv := New(configWithout(t, "mvcc.enabled", "watch.enabled", "lease.enabled"), nil, tc.admin,
				append(tc.opts, WithDatabaseServiceRegistry(dbRegistry))...)

			for svc, err := range resolveGated(srv.ServiceRegistry()) {
				var unsupported *service.CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Errorf("the registry serves %s (%v), want *service.CapabilityUnsupportedError", svc, err)
				}
			}
			for svc, refusal := range map[string]error{
				"mvcc": srv.gate.MVCCRefusal(), "watch": srv.gate.WatchRefusal(),
				"lease": srv.gate.LeaseRefusal(), "lock": srv.gate.LockRefusal(),
			} {
				if refusal == nil {
					t.Errorf("the listeners serve %s, want it refused", svc)
				}
			}
		})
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
