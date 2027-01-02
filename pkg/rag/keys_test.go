//go:build qrdb_vector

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

package rag

import (
	"context"
	"net"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

// inEachLayout runs test once for each key layout.
func inEachLayout(t *testing.T, test func(t *testing.T, layout ragkey.Layout)) {
	t.Helper()
	for name, layout := range map[string]ragkey.Layout{"this layout": ragkey.Members, "previous layout": ragkey.Colon} {
		t.Run(name, func(t *testing.T) {
			test(t, layout)
		})
	}
}

// TestKeys_StoredBytes pins the bytes of each name: a change of one loses the
// documents already stored.
func TestKeys_StoredBytes(t *testing.T) {
	ctx := t.Context()
	assert.Equal(t, "rag:a:b\x00\x00", NamespaceKeyPrefix(ctx, "a:b"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00record\x00\x00", DocumentKey(ctx, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00chunk\x00\x00", ChunkKeyPrefix(ctx, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00chunk\x00\x0012\x00\x00", ChunkKey(ctx, "a:b", "c:d", 12))
	assert.Equal(t, uint64(0x9e60692b81d4ff4a), ChunkVectorID("a:b", "c:d", 12))

	previous := ragkey.WithLayout(ctx, ragkey.Colon)
	assert.Equal(t, "rag:a:b:", NamespaceKeyPrefix(previous, "a:b"))
	assert.Equal(t, "rag:a:b:c:d:meta", DocumentKey(previous, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b:c:d:", ChunkKeyPrefix(previous, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b:c:d:12", ChunkKey(previous, "a:b", "c:d", 12))
}

func TestIsDocumentKey(t *testing.T) {
	inEachLayout(t, func(t *testing.T, layout ragkey.Layout) {
		ctx := ragkey.WithLayout(t.Context(), layout)
		assert.True(t, IsDocumentKey(ctx, DocumentKey(ctx, "n:s", "d:0")))
		assert.False(t, IsDocumentKey(ctx, ChunkKey(ctx, "n:s", "d:meta", 0)))
		assert.False(t, IsDocumentKey(ctx, ChunkKey(ctx, "n:s", "record", 0)))
		assert.False(t, IsDocumentKey(ctx, NamespaceKeyPrefix(ctx, "n:s")))
		assert.False(t, IsDocumentKey(ctx, ""))
	})
}

func TestChunkNumber(t *testing.T) {
	inEachLayout(t, testChunkNumber)
}

func testChunkNumber(t *testing.T, layout ragkey.Layout) {
	ctx := ragkey.WithLayout(t.Context(), layout)
	for _, n := range []int{0, 9, 10, 12345} {
		got, ok := ChunkNumber(ctx, "n:s", "d:1", ChunkKey(ctx, "n:s", "d:1", n))
		assert.True(t, ok)
		assert.Equal(t, n, got)
	}

	refused := map[string]string{
		"the document's record":           DocumentKey(ctx, "n:s", "d:1"),
		"the chunk prefix alone":          ChunkKeyPrefix(ctx, "n:s", "d:1"),
		"a document whose ID extends it":  ChunkKey(ctx, "n:s", "d:1:2", 0),
		"a document whose ID it extends":  ChunkKey(ctx, "n:s", "d", 0),
		"another document":                ChunkKey(ctx, "n:s", "e:1", 0),
		"another namespace":               ChunkKey(ctx, "n:t", "d:1", 0),
		"a number with a sign":            ChunkKeyPrefix(ctx, "n:s", "d:1") + "+1",
		"a negative number":               ChunkKey(ctx, "n:s", "d:1", -1),
		"a number with a leading zero":    ChunkKeyPrefix(ctx, "n:s", "d:1") + "01",
		"a number past the integer range": ChunkKeyPrefix(ctx, "n:s", "d:1") + "99999999999999999999",
		"an empty key":                    "",
	}
	for name, key := range refused {
		t.Run(name, func(t *testing.T) {
			got, ok := ChunkNumber(ctx, "n:s", "d:1", key)
			assert.False(t, ok)
			assert.Zero(t, got)
		})
	}
}

// TestIngest_StoresOnlyBuiltNames ingests documents into stores that record
// every write, and requires the names written to be exactly those the exported
// functions build.
func TestIngest_StoresOnlyBuiltNames(t *testing.T) {
	inEachLayout(t, testIngestStoresOnlyBuiltNames)
}

func testIngestStoresOnlyBuiltNames(t *testing.T, layout ragkey.Layout) {
	ctx := ragkey.WithLayout(t.Context(), layout)
	documents := []struct{ namespace, id string }{
		{"plain", "doc"},
		{"team:docs", "manual:v2"},
		{":", ":"},
		{"a/b c%\x00é", "x:0:meta/\n%3A"},
	}
	for _, d := range documents {
		t.Run(d.namespace+"|"+d.id, func(t *testing.T) {
			var keys []string
			kv := newMockKVStore()
			kv.putFn = func(_ context.Context, key string, value []byte) error {
				keys = append(keys, key)
				kv.store[key] = value
				return nil
			}
			var ids []uint64
			vec := newMockVecStore(nil, nil)
			vec.upsertFn = func(_ context.Context, req *UpsertVecRequest) (*UpsertVecResponse, error) {
				assert.Equal(t, d.namespace, req.Namespace)
				ids = append(ids, req.ID)
				return &UpsertVecResponse{Success: true}, nil
			}

			resp, err := NewIngestor(newMockEmbProvider(nil), vec, kv, 0).Ingest(ctx, &IngestRequest{
				Document:    &Document{ID: d.id, Text: "one two three four five six seven eight nine ten"},
				Namespace:   d.namespace,
				ChunkConfig: &chunker.Config{Strategy: "fixed", ChunkSize: 4, MinSize: 1},
			})
			require.NoError(t, err)
			require.Greater(t, resp.ChunkCount, 10, "chunk numbers of more than one digit")

			wantKeys := []string{DocumentKey(ctx, d.namespace, d.id)}
			var wantIDs []uint64
			for i := range resp.ChunkCount {
				wantKeys = append(wantKeys, ChunkKey(ctx, d.namespace, d.id, i))
				wantIDs = append(wantIDs, ChunkVectorID(d.namespace, d.id, i))
			}
			assert.ElementsMatch(t, wantKeys, keys)
			assert.ElementsMatch(t, wantIDs, ids)

			listed, err := kv.Scan(ctx, ChunkKeyPrefix(ctx, d.namespace, d.id))
			require.NoError(t, err)
			var numbers []int
			for key := range listed {
				if n, ok := ChunkNumber(ctx, d.namespace, d.id, key); ok {
					numbers = append(numbers, n)
				}
			}
			var want []int
			for i := range resp.ChunkCount {
				want = append(want, i)
			}
			assert.ElementsMatch(t, want, numbers)
		})
	}
}

// kvReads answers the generic List and Scan calls from a store.
type kvReads struct {
	pb.UnimplementedQRDBServiceServer
	kv KVStore
}

func (r *kvReads) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	stored, err := r.kv.Scan(ctx, req.GetPrefix())
	return &pb.ScanResponse{Pairs: stored}, err
}

func (r *kvReads) List(ctx context.Context, req *pb.ListRequest) (*pb.ListResponse, error) {
	stored, err := r.kv.Scan(ctx, req.GetPrefix())
	resp := &pb.ListResponse{}
	for key := range stored {
		resp.Keys = append(resp.Keys, key)
	}
	slices.Sort(resp.Keys)
	return resp, err
}

// dialKVReads serves kvReads over gRPC and returns a client of it.
func dialKVReads(t *testing.T, kv KVStore) pb.QRDBServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer()
	pb.RegisterQRDBServiceServer(srv, &kvReads{kv: kv})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewQRDBServiceClient(conn)
}

// TestIngest_KeysCrossGenericReads reads ingested documents back through the
// generic List and Scan calls over gRPC, which refuse a key that is not valid
// UTF-8. One such key fails the whole answer, other documents' keys included.
func TestIngest_KeysCrossGenericReads(t *testing.T) {
	inEachLayout(t, func(t *testing.T, layout ragkey.Layout) {
		ctx := ragkey.WithLayout(t.Context(), layout)
		vec, kv := newMemVecStore(), newMockKVStore()
		ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)
		documents := []struct{ namespace, id, text string }{
			{"plain", "doc", "plain text"},
			{"zero\x00byte", "doc", "namespace"},
			{"plain", "\x00", "documentID"},
			{"é\x00", "\x00\x01", "both names"},
		}
		for _, d := range documents {
			ingestIn(t, ing, layout, d.namespace, d.id, d.text)
		}

		client := dialKVReads(t, kv)
		list, err := client.List(ctx, &pb.ListRequest{Prefix: "rag:"})
		require.NoError(t, err)
		scan, err := client.Scan(ctx, &pb.ScanRequest{Prefix: "rag:"})
		require.NoError(t, err)
		assert.Len(t, list.GetKeys(), len(kv.store))
		for _, d := range documents {
			key := ChunkKey(ctx, d.namespace, d.id, 0)
			assert.Contains(t, list.GetKeys(), key)
			assert.Contains(t, list.GetKeys(), DocumentKey(ctx, d.namespace, d.id))
			assert.Equal(t, d.text, string(scan.GetPairs()[key]))
			assert.Equal(t, d.text, searchTexts(t, vec, kv, layout, d.namespace)[d.id])
		}
	})
}

// A name that is not valid UTF-8 is refused before the text is embedded, and
// nothing is stored.
func TestIngest_RefusesNamesThatAreNotText(t *testing.T) {
	inEachLayout(t, func(t *testing.T, layout ragkey.Layout) {
		emb := newMockEmbProvider(nil)
		emb.batchEmbedFn = func(context.Context, *BatchEmbedRequest) (*BatchEmbedResponse, error) {
			t.Error("the text was embedded")
			return &BatchEmbedResponse{}, nil
		}
		vec, kv := newMemVecStore(), newMockKVStore()
		ingest := func(namespace, docID string) error {
			_, err := NewIngestor(emb, vec, kv, 0).Ingest(ragkey.WithLayout(t.Context(), layout), &IngestRequest{
				Document: &Document{ID: docID, Text: "text"}, Namespace: namespace,
			})
			return err
		}

		var nsErr *InvalidNamespaceError
		require.ErrorAs(t, ingest("a\xff", "doc"), &nsErr)
		assert.Equal(t, "a\xff", nsErr.Namespace)
		var chunkErr *ChunkingError
		require.ErrorAs(t, ingest("ns", "doc\xc3"), &chunkErr)
		assert.Contains(t, chunkErr.Error(), `"doc\xc3" is not valid UTF-8`)
		assert.Empty(t, kv.store)
		assert.Empty(t, vec.vectors)
	})
}
