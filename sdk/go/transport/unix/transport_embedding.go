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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.EmbeddingClient = (*Transport)(nil)

// protoEmbeddingsToMatrix converts repeated EmbeddingVector to a [][]float32.
func protoEmbeddingsToMatrix(vectors []*pb.EmbeddingVector) [][]float32 {
	out := make([][]float32, len(vectors))
	for i, v := range vectors {
		out[i] = v.GetValues()
	}
	return out
}

// protoEmbeddingUsage converts a proto EmbeddingUsage to its transport form.
func protoEmbeddingUsage(u *pb.EmbeddingUsage) *transport.UsageInfo {
	if u == nil {
		return nil
	}
	return &transport.UsageInfo{
		PromptTokens: int(u.GetPromptTokens()),
		TotalTokens:  int(u.GetTotalTokens()),
	}
}

// Embed generates embedding vectors via the Embed RPC over the Unix domain
// socket.
func (t *Transport) Embed(ctx context.Context, req *transport.EmbedRequest) (*transport.EmbedResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.Embed(ctx, &pb.EmbedRequest{
		Texts:    req.Texts,
		Model:    req.Model,
		Provider: req.Provider,
	})
	if err != nil {
		return nil, mapGRPCError("Embed", err)
	}
	return &transport.EmbedResponse{
		Embeddings: protoEmbeddingsToMatrix(resp.GetEmbeddings()),
		Model:      resp.GetModel(),
		Cached:     resp.GetCached(),
		Usage:      protoEmbeddingUsage(resp.GetUsage()),
	}, nil
}

// BatchEmbed embeds a large set of texts via the BatchEmbed RPC over the
// Unix domain socket.
func (t *Transport) BatchEmbed(ctx context.Context, req *transport.BatchEmbedRequest) (*transport.BatchEmbedResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.BatchEmbed(ctx, &pb.BatchEmbedRequest{
		Texts:     req.Texts,
		Model:     req.Model,
		Provider:  req.Provider,
		BatchSize: int32(req.BatchSize),
	})
	if err != nil {
		return nil, mapGRPCError("BatchEmbed", err)
	}
	return &transport.BatchEmbedResponse{
		Embeddings: protoEmbeddingsToMatrix(resp.GetEmbeddings()),
		Model:      resp.GetModel(),
		Usage:      protoEmbeddingUsage(resp.GetTotalUsage()),
	}, nil
}

// ListEmbeddingModels returns a provider's models via the
// ListEmbeddingModels RPC over the Unix domain socket.
func (t *Transport) ListEmbeddingModels(ctx context.Context, provider string) (*transport.ListEmbeddingModelsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.ListEmbeddingModels(ctx, &pb.ListEmbeddingModelsRequest{Provider: provider})
	if err != nil {
		return nil, mapGRPCError("ListEmbeddingModels", err)
	}
	models := make([]transport.EmbeddingModelInfo, len(resp.GetModels()))
	for i, m := range resp.GetModels() {
		models[i] = transport.EmbeddingModelInfo{
			Name:       m.GetName(),
			Dimensions: int(m.GetDimensions()),
			MaxTokens:  int(m.GetMaxTokens()),
		}
	}
	return &transport.ListEmbeddingModelsResponse{Models: models}, nil
}
