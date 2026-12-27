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

package grpc

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Embedding conversion helpers
// ---------------------------------------------------------------------------

// embeddingsToProto converts a [][]float32 matrix to repeated EmbeddingVector.
func embeddingsToProto(vectors [][]float32) []*pb.EmbeddingVector {
	out := make([]*pb.EmbeddingVector, len(vectors))
	for i, v := range vectors {
		out[i] = &pb.EmbeddingVector{Values: v}
	}
	return out
}

// embeddingUsageToProto converts a service UsageInfo to its protobuf form.
func embeddingUsageToProto(u *service.UsageInfo) *pb.EmbeddingUsage {
	if u == nil {
		return nil
	}
	return &pb.EmbeddingUsage{
		PromptTokens: int32(u.PromptTokens),
		TotalTokens:  int32(u.TotalTokens),
	}
}

// ---------------------------------------------------------------------------
// Embedding handlers
// ---------------------------------------------------------------------------

// Embed generates embedding vectors for one or more texts.
func (s *qrdbServiceServer) Embed(ctx context.Context, req *pb.EmbedRequest) (*pb.EmbedResponse, error) {
	if s.embeddingSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "embedding"})
	}
	resp, err := s.embeddingSvc.Embed(ctx, &service.EmbedRequest{
		Texts:    req.GetTexts(),
		Model:    req.GetModel(),
		Provider: req.GetProvider(),
	})
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.EmbedResponse{
		Embeddings: embeddingsToProto(resp.Embeddings),
		Model:      resp.Model,
		Usage:      embeddingUsageToProto(resp.Usage),
		Cached:     resp.Cached,
	}, nil
}

// BatchEmbed embeds a large set of texts in provider sub-batches.
func (s *qrdbServiceServer) BatchEmbed(ctx context.Context, req *pb.BatchEmbedRequest) (*pb.BatchEmbedResponse, error) {
	if s.embeddingSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "embedding"})
	}
	resp, err := s.embeddingSvc.BatchEmbed(ctx, &service.BatchEmbedRequest{
		Texts:     req.GetTexts(),
		Model:     req.GetModel(),
		Provider:  req.GetProvider(),
		BatchSize: int(req.GetBatchSize()),
	})
	if err != nil {
		return nil, mapServiceError(err)
	}
	return &pb.BatchEmbedResponse{
		Embeddings: embeddingsToProto(resp.Embeddings),
		Model:      resp.Model,
		TotalUsage: embeddingUsageToProto(resp.TotalUsage),
	}, nil
}

// ListEmbeddingModels returns the embedding models available from a provider.
func (s *qrdbServiceServer) ListEmbeddingModels(ctx context.Context, req *pb.ListEmbeddingModelsRequest) (*pb.ListEmbeddingModelsResponse, error) {
	if s.embeddingSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "embedding"})
	}
	resp, err := s.embeddingSvc.ListModels(ctx, &service.ListEmbeddingModelsRequest{
		Provider: req.GetProvider(),
	})
	if err != nil {
		return nil, mapServiceError(err)
	}
	models := make([]*pb.EmbeddingModelInfo, len(resp.Models))
	for i := range resp.Models {
		models[i] = &pb.EmbeddingModelInfo{
			Name:       resp.Models[i].Name,
			Dimensions: int32(resp.Models[i].Dimensions),
			MaxTokens:  int32(resp.Models[i].MaxTokens),
		}
	}
	return &pb.ListEmbeddingModelsResponse{Models: models}, nil
}
