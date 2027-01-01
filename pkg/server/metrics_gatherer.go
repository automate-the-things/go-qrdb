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
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// MetricsGatherer returns what /metrics serves by default, and what the
// desktop binding's embedded node reports as its metrics text: the process
// registry (pkg/util/metrics, the qrdb_* series and the Go runtime) together
// with the shared go-quicraft collector's registry (the quicraft_* series).
// The process registry is read on every Gather, so a test that swaps it with
// metrics.SetRegistry is scraped as swapped.
func MetricsGatherer() prometheus.Gatherer {
	return prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
		return prometheus.Gatherers{metrics.Registry(), database.SharedRaftMetrics().Registry}.Gather()
	})
}
