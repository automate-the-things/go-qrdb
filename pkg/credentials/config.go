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

package credentials

import "time"

const (
	// StrategyManual stores credentials in-memory with blocking retrieval
	// until a credential is submitted.
	StrategyManual = "manual"

	// StrategyBarrier stores credentials encrypted via the seal StorageBarrier.
	StrategyBarrier = "barrier"
)

// validStrategies is the set of recognized credential strategies.
var validStrategies = map[string]bool{
	StrategyManual:  true,
	StrategyBarrier: true,
}

// Config holds the configuration for a CredentialService.
type Config struct {
	// Strategy selects the credential storage strategy.
	// Valid values are "manual" and "barrier".
	Strategy string

	// Backend names the registered backend the barrier strategy keeps its
	// records in (RegisterBackend). Empty selects LocalBackend, the barrier
	// store itself. A name that is not registered fails construction with
	// *UnknownBackendError. The manual strategy keeps values in memory and
	// accepts only the local backend.
	Backend string

	// BackendOptions are passed to the backend's factory.
	BackendOptions map[string]string
}

// DefaultRotationCheckPeriod is the server rotation scheduler's period when
// neither WithCredentialRotationPeriod nor
// seal.credential_rotation_check_period sets one.
const DefaultRotationCheckPeriod = time.Minute
