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

package tenant

// isolationFloorGate holds the activation check of the cluster isolation
// floor (the features of lifecycle.IsolationFloorFeatures). A floor written
// before every member can honour it would be read differently across the
// cluster, so a change of the floor is refused until the check passes. FIPS
// mode is not exempt: its strict floor waits on the same check.
type isolationFloorGate struct {
	isolationFloorRequired func() error
}

// isolationFloorOpen is nil when a floor change may be written, else the
// check's refusal (a *feature.NotActiveError naming the inactive feature). A
// service with no check wired gates nothing.
func (g isolationFloorGate) isolationFloorOpen() error {
	if g.isolationFloorRequired == nil {
		return nil
	}
	return g.isolationFloorRequired()
}

// SetIsolationFloorGate injects the isolation-floor activation check on a
// service built without options (NewKVTenantService); see
// WithIsolationFloorGate.
func (g *isolationFloorGate) SetIsolationFloorGate(required func() error) {
	g.isolationFloorRequired = required
}

// WithIsolationFloorGate injects the isolation-floor activation check: while
// required returns an error, SetClusterIsolationPolicy writes nothing and
// returns that error for any real change of the floor. A floor already at the
// wanted value answers nil with the gate closed. A nil check gates nothing.
func WithIsolationFloorGate(required func() error) TenantServiceOption {
	return func(s *TenantService) { s.isolationFloorRequired = required }
}

// IsolationFloorWiring is implemented by the tenant service
// NewKVTenantService returns, so the server can wire the isolation-floor
// activation check on a service it builds without options.
type IsolationFloorWiring interface {
	SetIsolationFloorGate(required func() error)
}

var _ IsolationFloorWiring = (*kvTenantService)(nil)
