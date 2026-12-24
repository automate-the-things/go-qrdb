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
