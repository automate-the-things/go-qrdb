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

package searchopts

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCheck_RefusesWhatTheWireCannotCarry(t *testing.T) {
	filter := map[string]interface{}{"k": "v"}
	refused := map[string]error{
		"k-NN filter":            CheckSimilar(&transport.SearchSimilarRequest{MetadataFilter: filter}),
		"k-NN include vectors":   CheckSimilar(&transport.SearchSimilarRequest{IncludeVectors: true}),
		"k-NN include metadata":  CheckSimilar(&transport.SearchSimilarRequest{IncludeMetadata: true}),
		"k-NN ef too large":      CheckSimilar(&transport.SearchSimilarRequest{EfSearch: math.MaxInt32 + 1}),
		"by ID filter":           CheckByID(&transport.SearchByIDRequest{MetadataFilter: filter}),
		"by ID exclude self":     CheckByID(&transport.SearchByIDRequest{ExcludeSelf: true}),
		"by ID include vectors":  CheckByID(&transport.SearchByIDRequest{IncludeVectors: true}),
		"by ID include metadata": CheckByID(&transport.SearchByIDRequest{IncludeMetadata: true}),
		"by ID ef too small":     CheckByID(&transport.SearchByIDRequest{EfSearch: math.MinInt32 - 1}),
		"hybrid OR":              CheckHybrid(&transport.HybridSearchRequest{FilterOperator: "OR"}),
		"hybrid reranking":       CheckHybrid(&transport.HybridSearchRequest{RerankingAlgorithm: "weighted"}),
		"hybrid include vectors": CheckHybrid(&transport.HybridSearchRequest{IncludeVectors: true}),
	}
	for name, err := range refused {
		t.Run(name, func(t *testing.T) {
			var unsupported *transport.CapabilityUnsupportedError
			require.ErrorAs(t, err, &unsupported)
			assert.NotEmpty(t, unsupported.Message)
		})
	}
}

func TestCheck_PassesWhatTheWireCarries(t *testing.T) {
	bound := new(float32(0))
	assert.NoError(t, CheckSimilar(&transport.SearchSimilarRequest{K: 1, EfSearch: 100, MinScore: bound}))
	assert.NoError(t, CheckByID(&transport.SearchByIDRequest{K: 1, EfSearch: 100, MinScore: bound}))
	assert.NoError(t, CheckHybrid(&transport.HybridSearchRequest{
		K: 1, EfSearch: 100, MinScore: bound, FilterOperator: "and", IncludeMetadata: true,
		MetadataFilter: map[string]interface{}{"k": "v"},
	}))
}

func TestMinScore_AbsentIsNotZero(t *testing.T) {
	assert.Nil(t, MinScore(nil))
	assert.Equal(t, new(float64(0)), MinScore(new(float32(0))))
	assert.Equal(t, new(float64(-2.5)), MinScore(new(float32(-2.5))))
}
