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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// CredentialSealedFormatRequired returns the check
// credentials.CredentialService.SetSealedFormatGate takes on host. A nil host,
// or a standalone node, which is its own whole cluster, gets nil: the sealed
// value format is written from the first start. A clustered node writes it
// once featuregate.CredentialSealedValues and
// featuregate.CredentialAlgorithmHeader are both active cluster-wide, because a
// member that predates either would hand the ciphertext out as the credential
// value. A clustered host that gates no features cannot tell, so it keeps
// writing plaintext.
func CredentialSealedFormatRequired(host service.Host) func() bool {
	if host == nil || standaloneHost(host) {
		return nil
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return func() bool { return false }
	}
	return func() bool {
		return gated.FeatureEnabled(0, featuregate.CredentialSealedValues) &&
			gated.FeatureEnabled(0, featuregate.CredentialAlgorithmHeader)
	}
}
