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

import "github.com/jeremyhahn/go-qrdb/pkg/feature"

// dataFeatureRecorder is a host that gates no feature and records each data
// feature (featuregate.IsDataFeature) before the feature's first write: a
// standalone node's backend.LocalBackend.
type dataFeatureRecorder interface {
	RecordDataFeature(shardID uint64, f feature.Feature) error
}

// ungatedRecorder presents such a host to a service that is given its feature
// gates apart from its host, as the vector service is. The host runs one
// binary, so every feature of the build is on.
type ungatedRecorder struct {
	dataFeatureRecorder
}

// FeatureEnabled implements service.FeatureGatedHost.
func (ungatedRecorder) FeatureEnabled(uint64, feature.Feature) bool { return true }
