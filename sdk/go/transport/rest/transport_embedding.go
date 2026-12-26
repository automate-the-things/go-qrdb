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
	"context"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.EmbeddingClient = (*Transport)(nil)

// Embed generates embedding vectors. Maps to POST /v1/embeddings. The REST
// JSON shapes match the transport request/response contracts exactly.
func (t *Transport) Embed(ctx context.Context, req *transport.EmbedRequest) (*transport.EmbedResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var resp transport.EmbedResponse
	if err := t.postJSONDecode(ctx, "Embed", "/v1/embeddings", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// BatchEmbed embeds a large set of texts. Maps to POST /v1/embeddings/batch.
func (t *Transport) BatchEmbed(ctx context.Context, req *transport.BatchEmbedRequest) (*transport.BatchEmbedResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var resp transport.BatchEmbedResponse
	if err := t.postJSONDecode(ctx, "BatchEmbed", "/v1/embeddings/batch", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ListEmbeddingModels returns a provider's models. Maps to
// GET /v1/embedding/models?provider=<provider>.
func (t *Transport) ListEmbeddingModels(ctx context.Context, provider string) (*transport.ListEmbeddingModelsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	path := "/v1/embedding/models"
	if provider != "" {
		path += "?provider=" + url.QueryEscape(provider)
	}
	var resp transport.ListEmbeddingModelsResponse
	if err := t.getJSONDecode(ctx, "ListEmbeddingModels", path, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}
