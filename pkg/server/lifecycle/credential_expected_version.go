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
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// CredentialExpectedVersionRequired returns the check
// credentials.CredentialService.SetExpectedVersionGate takes on host. A nil
// host, or a standalone node, which is its own whole cluster, gets nil: its
// plain store raises the version from the first start. A clustered node
// allows the conditional store once
// featuregate.CredentialStoreRaisesVersion is active cluster-wide, because a
// member that predates it overwrites a value under the version it had, and a
// caller expecting that version would not see the store in between
// (docs/SPEC.md row credential-expected-version). A clustered host that
// gates no features cannot tell, so it keeps refusing.
func CredentialExpectedVersionRequired(host service.Host) func() bool {
	if host == nil || standaloneHost(host) {
		return nil
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return func() bool { return false }
	}
	return func() bool { return gated.FeatureEnabled(0, featuregate.CredentialStoreRaisesVersion) }
}
