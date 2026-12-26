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
