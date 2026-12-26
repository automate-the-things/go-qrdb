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

// Package searchopts holds what the gRPC, Unix socket, QUIC and MCP transports
// share about vector search options: an option their wire form cannot carry is
// refused, so that none is dropped without a word.
package searchopts

import (
	"math"
	"strings"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// CheckSimilar refuses the options of a k-NN search the wire cannot carry.
func CheckSimilar(req *transport.SearchSimilarRequest) error {
	return check(req.EfSearch,
		option{"metadata_filter on a k-NN search", len(req.MetadataFilter) > 0},
		option{"include_vectors", req.IncludeVectors},
		option{"include_metadata", req.IncludeMetadata},
	)
}

// CheckByID refuses the options of a search by ID the wire cannot carry.
func CheckByID(req *transport.SearchByIDRequest) error {
	return check(req.EfSearch,
		option{"metadata_filter on a search by ID", len(req.MetadataFilter) > 0},
		option{"exclude_self", req.ExcludeSelf},
		option{"include_vectors", req.IncludeVectors},
		option{"include_metadata", req.IncludeMetadata},
	)
}

// CheckHybrid refuses the options of a hybrid search the wire cannot carry. A
// hybrid result always holds its metadata, so include_metadata is honoured.
func CheckHybrid(req *transport.HybridSearchRequest) error {
	return check(req.EfSearch,
		option{"filter_operator " + req.FilterOperator, req.FilterOperator != "" && !strings.EqualFold(req.FilterOperator, "AND")},
		option{"reranking_algorithm", req.RerankingAlgorithm != ""},
		option{"include_vectors", req.IncludeVectors},
	)
}

// MinScore is the wire form of a score bound; absent stays absent.
func MinScore(minScore *float32) *float64 {
	if minScore == nil {
		return nil
	}
	return new(float64(*minScore))
}

// option is one option a request may set.
type option struct {
	name string
	set  bool
}

// check refuses a search width the wire's int32 cannot hold and the first of
// options that is set.
func check(efSearch int, options ...option) error {
	if efSearch > math.MaxInt32 || efSearch < math.MinInt32 {
		return &transport.CapabilityUnsupportedError{Message: "ef_search is out of range"}
	}
	for _, o := range options {
		if o.set {
			return &transport.CapabilityUnsupportedError{Message: o.name + " is not supported on this transport"}
		}
	}
	return nil
}
