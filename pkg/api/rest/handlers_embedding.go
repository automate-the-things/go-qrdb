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

package rest

import (
	"encoding/json"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Embedding request/response types
// ---------------------------------------------------------------------------

// embedTextRequest is the JSON payload for POST /v1/embeddings.
type embedTextRequest struct {
	Texts    []string `json:"texts"`
	Model    string   `json:"model,omitempty"`
	Provider string   `json:"provider,omitempty"`
}

// embedTextResponse is the JSON payload returned by POST /v1/embeddings.
type embedTextResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
	Model      string      `json:"model"`
	Cached     bool        `json:"cached"`
	Usage      *usageInfo  `json:"usage,omitempty"`
}

// batchEmbedRequest is the JSON payload for POST /v1/embeddings/batch.
type batchEmbedRequest struct {
	Texts     []string `json:"texts"`
	Model     string   `json:"model,omitempty"`
	Provider  string   `json:"provider,omitempty"`
	BatchSize int      `json:"batch_size,omitempty"`
}

// batchEmbedResponse is the JSON payload returned by POST /v1/embeddings/batch.
type batchEmbedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
	Model      string      `json:"model"`
	Usage      *usageInfo  `json:"usage,omitempty"`
}

// usageInfo reports token usage for an embedding request.
type usageInfo struct {
	PromptTokens int `json:"prompt_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

// listModelsResponse is the JSON payload returned by GET /v1/embedding/models.
type listModelsResponse struct {
	Models []modelInfo `json:"models"`
}

// modelInfo describes an embedding model available from a provider.
type modelInfo struct {
	Name       string `json:"name"`
	Dimensions int    `json:"dimensions,omitempty"`
	MaxTokens  int    `json:"max_tokens,omitempty"`
}

// ---------------------------------------------------------------------------
// Embedding handlers
// ---------------------------------------------------------------------------

// handleEmbedText handles POST /v1/embeddings. It generates embeddings for
// the provided texts using the configured embedding service, returning one
// vector per input text in the same order.
func (s *Server) handleEmbedText(w http.ResponseWriter, r *http.Request) {
	if s.embeddingSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "embedding"})
		return
	}

	var req embedTextRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	if len(req.Texts) == 0 {
		writeErrorJSON(w, http.StatusBadRequest, &EmbeddingEmptyTextsError{})
		return
	}

	resp, err := s.embeddingSvc.Embed(r.Context(), &service.EmbedRequest{
		Texts:    req.Texts,
		Model:    req.Model,
		Provider: req.Provider,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	out := embedTextResponse{
		Embeddings: resp.Embeddings,
		Model:      resp.Model,
		Cached:     resp.Cached,
	}
	if resp.Usage != nil {
		out.Usage = &usageInfo{
			PromptTokens: resp.Usage.PromptTokens,
			TotalTokens:  resp.Usage.TotalTokens,
		}
	}
	writeJSON(w, out)
}

// handleBatchEmbed handles POST /v1/embeddings/batch. It splits large text
// lists into provider sub-batches and aggregates the results in input order.
func (s *Server) handleBatchEmbed(w http.ResponseWriter, r *http.Request) {
	if s.embeddingSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "embedding"})
		return
	}

	var req batchEmbedRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	if len(req.Texts) == 0 {
		writeErrorJSON(w, http.StatusBadRequest, &EmbeddingEmptyTextsError{})
		return
	}

	resp, err := s.embeddingSvc.BatchEmbed(r.Context(), &service.BatchEmbedRequest{
		Texts:     req.Texts,
		Model:     req.Model,
		Provider:  req.Provider,
		BatchSize: req.BatchSize,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	out := batchEmbedResponse{
		Embeddings: resp.Embeddings,
		Model:      resp.Model,
	}
	if resp.TotalUsage != nil {
		out.Usage = &usageInfo{
			PromptTokens: resp.TotalUsage.PromptTokens,
			TotalTokens:  resp.TotalUsage.TotalTokens,
		}
	}
	writeJSON(w, out)
}

// handleListEmbeddingModels handles GET /v1/embedding/models. It returns the
// list of embedding models available from the default or specified provider.
func (s *Server) handleListEmbeddingModels(w http.ResponseWriter, r *http.Request) {
	if s.embeddingSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "embedding"})
		return
	}

	provider := r.URL.Query().Get("provider")

	resp, err := s.embeddingSvc.ListModels(r.Context(), &service.ListEmbeddingModelsRequest{
		Provider: provider,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	models := make([]modelInfo, len(resp.Models))
	for i, m := range resp.Models {
		models[i] = modelInfo{
			Name:       m.Name,
			Dimensions: m.Dimensions,
			MaxTokens:  m.MaxTokens,
		}
	}
	writeJSON(w, listModelsResponse{Models: models})
}
