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

package featuregate

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// The data features, one per build tag whose packages write stored data of
// their own (SPEC row feature-data-manifest). A data feature says that a
// data directory holds, or that its cluster may write, the data of its
// build tag. Only a build with the tag supports it: the tag's
// <name>_feature.go appends it to supported. The names are declared in
// every build, so a build without the tag can say which one it lacks.
//
// They are apart from VectorEngine, TimeSeriesRetention and the
// VerifiableLog features, which every build supports with or without the
// tag: those say that a build understands a command or a format, and the
// start-up recording has written them to directories that never held such
// data.
//
// qrdb_mysql, qrdb_pgsql and qrdb_etcd write no data of their own, and no
// node writes the full-text index of qrdb_fts, so none of them has one.
const (
	// TimeSeriesData is the data of a qrdb_ts build: the points, the metric
	// and tag indexes and the retention policies of pkg/timeseries.
	TimeSeriesData feature.Feature = "timeseries-data"
	// VectorData is the data of a qrdb_vector build: the vectors and
	// namespaces of pkg/vector.
	VectorData feature.Feature = "vector-data"
	// VerifiableLogData is the data of a qrdb_vlog build: the log tables of
	// pkg/vlog.
	VerifiableLogData feature.Feature = "vlog-data"
	// SQLData is the data of a qrdb_sql build: relational rows, whose keys
	// and values only the codecs of pkg/sql/catalog encode and decode.
	SQLData feature.Feature = "sql-data"
)

// dataFeatureTags names the build tag of each data feature.
var dataFeatureTags = map[feature.Feature]string{
	TimeSeriesData:    "qrdb_ts",
	VectorData:        "qrdb_vector",
	VerifiableLogData: "qrdb_vlog",
	SQLData:           "qrdb_sql",
}

// IsDataFeature reports whether f is a data feature: one that the start-up
// recording of a standalone node leaves out (StartupFeatures). A cluster
// member records it when the gate activates it, which can be before any of
// its data is written.
func IsDataFeature(f feature.Feature) bool {
	_, ok := dataFeatureTags[f]
	return ok
}

// StartupFeatures returns the features a node without a feature gate
// commits to its ledger at start: every feature this binary implements
// except the data features. It uses each of those from its first start; a
// data feature recorded before its data is written would refuse the
// directory to a build without the tag for data that is not there.
func StartupFeatures() []feature.Feature {
	return slices.DeleteFunc(Supported(), IsDataFeature)
}
