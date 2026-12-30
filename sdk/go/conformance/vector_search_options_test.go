//go:build qrdb_vector

package conformance

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A search option means the same on every transport: each cell stores the same
// vectors through one transport and searches them over it, and every answer is
// compared with the one worked out by hand, so the transports agree with each
// other as well.

// vectorHit is the part of a search result every transport carries.
type vectorHit struct {
	id    uint64
	score float32
}

func vectorHits(results []*transport.VectorSearchResult) []vectorHit {
	hits := make([]vectorHit, 0, len(results))
	for _, r := range results {
		hits = append(hits, vectorHit{r.ID, r.Score})
	}
	return hits
}

// vectorCell is one transport's client and the context its calls carry.
type vectorCell struct {
	client transport.VectorClient
	ctx    context.Context
}

func bootVectorCell(t *testing.T, tk transportKind) vectorCell {
	t.Helper()
	var c userClients
	client := bootAuthorizedCell(t, tk, func(n *node.Node) {
		c.roleID, _ = seedIdentityFixtures(t, n, permission.VectorNamespaceCreate, permission.VectorBatchUpsert,
			permission.VectorSearchSimilar, permission.VectorHybridSearch, permission.VectorSearchByID)
	})
	return vectorCell{client: client.Vector(), ctx: c.callerCtx(t, tk)}
}

// store creates a namespace and puts vectors, by ascending ID from 1, in it.
func (c vectorCell) store(t *testing.T, req *transport.CreateNamespaceRequest, vectors []*transport.VectorData) {
	t.Helper()
	req.Dimension = uint32(len(vectors[0].Vector))
	if _, err := c.client.CreateNamespace(c.ctx, req); err != nil {
		t.Fatalf("CreateNamespace(%s): %v", req.Namespace, err)
	}
	if _, err := c.client.BatchUpsert(c.ctx, &transport.BatchUpsertRequest{Namespace: req.Namespace, Vectors: vectors}); err != nil {
		t.Fatalf("BatchUpsert(%s): %v", req.Namespace, err)
	}
}

// search is one of the three searches with the options every transport takes.
type search func(namespace string, k, efSearch int, minScore *float32) ([]vectorHit, error)

func (c vectorCell) similar(query []float32) search {
	return func(namespace string, k, efSearch int, minScore *float32) ([]vectorHit, error) {
		resp, err := c.client.SearchSimilar(c.ctx, &transport.SearchSimilarRequest{
			Namespace: namespace, QueryVector: query, K: k, EfSearch: efSearch, MinScore: minScore})
		if err != nil {
			return nil, err
		}
		return vectorHits(resp.Results), nil
	}
}

func (c vectorCell) hybrid(query []float32, filter map[string]interface{}) search {
	return func(namespace string, k, efSearch int, minScore *float32) ([]vectorHit, error) {
		resp, err := c.client.HybridSearch(c.ctx, &transport.HybridSearchRequest{
			Namespace: namespace, QueryVector: query, K: k, EfSearch: efSearch, MinScore: minScore, MetadataFilter: filter})
		if err != nil {
			return nil, err
		}
		return vectorHits(resp.Results), nil
	}
}

func (c vectorCell) byID(id uint64) search {
	return func(namespace string, k, efSearch int, minScore *float32) ([]vectorHit, error) {
		resp, err := c.client.SearchByID(c.ctx, &transport.SearchByIDRequest{
			Namespace: namespace, ID: id, K: k, EfSearch: efSearch, MinScore: minScore})
		if err != nil {
			return nil, err
		}
		return vectorHits(resp.Results), nil
	}
}

func TestVectorSearchOptions_SameOnEveryTransport(t *testing.T) {
	for _, tk := range userNotFoundTransports {
		t.Run(string(tk), func(t *testing.T) {
			c := bootVectorCell(t, tk)
			t.Run("min_score", c.assertMinScore)
			t.Run("ef_search", c.assertEfSearch)
			t.Run("refusals", c.assertRefusals)
		})
	}
}

// assertMinScore searches 60 vectors whose dot-product score against the query
// is 40 minus their ID, so scores run from 39 through 0 to -20. The three that
// match the filter are behind 49 nearer ones that do not.
func (c vectorCell) assertMinScore(t *testing.T) {
	const count = 60
	query := []float32{1, 0}
	rare := []uint64{50, 52, 55}
	vectors := make([]*transport.VectorData, 0, count)
	for id := uint64(1); id <= count; id++ {
		kind := "common"
		if slices.Contains(rare, id) {
			kind = "rare"
		}
		vectors = append(vectors, &transport.VectorData{
			ID: id, Vector: []float32{40 - float32(id), 0}, Metadata: map[string]interface{}{"kind": kind}})
	}
	c.store(t, &transport.CreateNamespaceRequest{
		Namespace: "scores", DistanceMetric: transport.DistanceDotProduct, IndexType: transport.IndexFlat}, vectors)

	upTo := func(last uint64) []uint64 {
		ids := make([]uint64, 0, last)
		for id := uint64(1); id <= last; id++ {
			ids = append(ids, id)
		}
		return ids
	}
	// A search by the ID 39 asks with the vector (1, 0), the query itself.
	similar, byID := c.similar(query), c.byID(39)
	hybrid := c.hybrid(query, map[string]interface{}{"kind": "rare"})
	for _, tc := range []struct {
		name     string
		search   search
		k        int
		minScore *float32
		want     []uint64
	}{
		{"k-NN absent", similar, count, nil, upTo(count)},
		{"k-NN zero", similar, count, new(float32(0)), upTo(40)},
		{"k-NN negative", similar, count, new(float32(-5)), upTo(45)},
		{"k-NN positive", similar, count, new(float32(37)), upTo(3)},
		{"by ID absent", byID, count, nil, upTo(count)},
		{"by ID zero", byID, count, new(float32(0)), upTo(40)},
		{"by ID negative", byID, count, new(float32(-5)), upTo(45)},
		{"hybrid absent", hybrid, len(rare), nil, rare},
		{"hybrid negative", hybrid, len(rare), new(float32(-12)), rare[:2]},
		{"hybrid zero", hybrid, len(rare), new(float32(0)), nil},
	} {
		got, err := tc.search("scores", tc.k, 0, tc.minScore)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		want := make([]vectorHit, 0, len(tc.want))
		for _, id := range tc.want {
			want = append(want, vectorHit{id, 40 - float32(id)})
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: got %v; want %v", tc.name, got, want)
		}
	}
}

// assertEfSearch searches an hnsw namespace of the narrowest width: the width
// a request names finds more of the true neighbours, which a flat index
// answers, than the namespace's own does.
func (c vectorCell) assertEfSearch(t *testing.T) {
	const count, queries, k = 400, 20, 5
	stream := rand.NewChaCha8([32]byte{7})
	random := func() []float32 {
		vec := make([]float32, 16)
		for i := range vec {
			vec[i] = float32(stream.Uint64()>>40)/(1<<23) - 1 // in [-1, 1)
		}
		return vec
	}
	vectors := make([]*transport.VectorData, 0, count)
	for id := uint64(1); id <= count; id++ {
		vectors = append(vectors, &transport.VectorData{ID: id, Vector: random(), Metadata: map[string]interface{}{"kind": "any"}})
	}
	for _, indexType := range []string{transport.IndexFlat, transport.IndexHNSW} {
		c.store(t, &transport.CreateNamespaceRequest{
			Namespace: indexType, DistanceMetric: transport.DistanceEuclidean, IndexType: indexType,
			IndexConfig: map[string]string{"m": "4", "ef_construction": "40", "ef_search": "1"},
		}, vectors)
	}
	asked := make([][]float32, queries)
	for i := range asked {
		asked[i] = random()
	}

	for name, ask := range map[string]func(i int) search{
		"k-NN":   func(i int) search { return c.similar(asked[i]) },
		"by ID":  func(i int) search { return c.byID(uint64(i + 1)) },
		"hybrid": func(i int) search { return c.hybrid(asked[i], map[string]interface{}{"kind": "any"}) },
	} {
		found := func(efSearch int) (n int) {
			for i := range queries {
				exact, err := ask(i)(transport.IndexFlat, k, efSearch, nil)
				if err != nil {
					t.Fatalf("%s: flat, ef_search %d: %v", name, efSearch, err)
				}
				got, err := ask(i)(transport.IndexHNSW, k, efSearch, nil)
				if err != nil {
					t.Fatalf("%s: hnsw, ef_search %d: %v", name, efSearch, err)
				}
				for _, hit := range got {
					if slices.Contains(exact, hit) {
						n++
					}
				}
			}
			return n
		}
		before, wide, after := found(0), found(count), found(0)
		if wide <= before {
			t.Errorf("%s: ef_search %d found %d true neighbours, the namespace's width %d; want more", name, count, wide, before)
		}
		if after != before {
			t.Errorf("%s: the namespace's width found %d before a wider request and %d after it", name, before, after)
		}
	}
}

// assertRefusals sends options no transport can honour.
func (c vectorCell) assertRefusals(t *testing.T) {
	c.store(t, &transport.CreateNamespaceRequest{
		Namespace: "refusals", DistanceMetric: transport.DistanceCosine, IndexType: transport.IndexFlat,
	}, []*transport.VectorData{{ID: 1, Vector: []float32{1, 0}}})
	for option, req := range map[string]*transport.HybridSearchRequest{
		"reranking_algorithm": {RerankingAlgorithm: "rrf"},
		"filter_operator":     {FilterOperator: "OR"},
	} {
		req.Namespace, req.QueryVector, req.K = "refusals", []float32{1, 0}, 1
		resp, err := c.client.HybridSearch(c.ctx, req)
		if err == nil {
			t.Errorf("%s was accepted: %+v", option, resp)
		} else if !strings.Contains(err.Error(), option) {
			t.Errorf("%s refused without naming it: %v", option, err)
		}
	}
	for name, ask := range map[string]search{
		"k-NN": c.similar([]float32{1, 0}), "by ID": c.byID(1), "hybrid": c.hybrid([]float32{1, 0}, nil),
	} {
		if hits, err := ask("refusals", 1, -1, nil); err == nil {
			t.Errorf("%s: a negative ef_search was accepted: %v", name, hits)
		} else if !strings.Contains(err.Error(), "ef_search") {
			t.Errorf("%s: a negative ef_search was refused without naming it: %v", name, err)
		}
	}
}
