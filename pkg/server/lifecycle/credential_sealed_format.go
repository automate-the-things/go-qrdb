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
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// gateCredentialFormats sets on svc what host's cluster features allow:
// featuregate.CredentialSealedValues alone admits the credential lifecycle and
// says that a value has to be sealed, and CredentialSealedFormatRequired says
// whether the sealed form may be written. A nil or standalone host gates
// neither.
func gateCredentialFormats(svc *credentials.CredentialService, host service.Host) {
	active := credentialFeaturesActive(host, featuregate.CredentialSealedValues)
	if active == nil {
		svc.SetSealedFormatGate(nil)
		return
	}
	svc.SetSealedFormatGate(active, CredentialSealedFormatRequired(host))
}

// CredentialSealedFormatRequired returns the check that says whether the
// sealed value form with an algorithm header may be written on host. A nil
// host, or a standalone node, which is its own whole cluster, gets nil: the
// form is written from the first start. A clustered node writes it once
// featuregate.CredentialSealedValues and featuregate.CredentialAlgorithmHeader
// are both active cluster-wide, because a member that predates either would
// hand the ciphertext out as the credential value. A clustered host that gates
// no features cannot tell, so it never writes the form.
func CredentialSealedFormatRequired(host service.Host) func() bool {
	return credentialFeaturesActive(host, featuregate.CredentialSealedValues, featuregate.CredentialAlgorithmHeader)
}

// credentialFeaturesActive returns the check that reports whether every one of
// features is active cluster-wide on host: nil on a nil or standalone host, and
// never true on a clustered host that gates no features.
func credentialFeaturesActive(host service.Host, features ...feature.Feature) func() bool {
	if host == nil || standaloneHost(host) {
		return nil
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return func() bool { return false }
	}
	return func() bool {
		for _, f := range features {
			if !gated.FeatureEnabled(0, f) {
				return false
			}
		}
		return true
	}
}
