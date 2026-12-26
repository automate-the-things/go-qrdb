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

package credentials

import "sync/atomic"

// expectedVersionGate holds the check that says whether every member of the
// cluster raises a credential's version on a plain store, the condition the
// conditional store waits for (docs/SPEC.md row credential-expected-version).
// A service and every service ForTenant derives from it share one holder, so
// a gate set on the system service reaches them all, before or after the
// derivation: ForTenant builds every tenant service with StrategyBarrier
// whatever the system service's strategy.
type expectedVersionGate struct {
	active atomic.Pointer[func() bool]
}

// SetExpectedVersionGate sets the check that says whether every member of
// the cluster raises a credential's version on a plain store. Until it
// reports true, a store conditional on the credential's version is refused
// with *ExpectedVersionInactiveError: a member that predates the change
// overwrites a value under the version it had, so a caller expecting that
// version could not see the store in between. A nil check, the default,
// reports active, which suits a standalone node. The server sets it on a
// clustered node to the activation of
// featuregate.CredentialStoreRaisesVersion, whatever the service's
// strategy, so that it reaches the tenant services derived from it.
func (s *CredentialService) SetExpectedVersionGate(active func() bool) {
	if active == nil {
		s.versionGate.active.Store(nil)
		return
	}
	s.versionGate.active.Store(&active)
}

// expectedVersionActive reports whether a store conditional on the
// credential's version may run: every member raises the version on a plain
// store.
func (s *CredentialService) expectedVersionActive() bool {
	if s.versionGate == nil {
		return true
	}
	fn := s.versionGate.active.Load()
	return fn == nil || (*fn)()
}
