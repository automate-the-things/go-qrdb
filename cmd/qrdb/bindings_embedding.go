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

package main

import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// EmbeddingBinding exposes the server's text-embedding service to the Wails
// frontend, mirroring the SDK EmbeddingClient. The service is node-wide, so
// no method takes a database: every call goes to the active connection's
// unscoped client. Requests and responses are the transport shapes, so the
// frontend sees the same JSON as the REST /v1/embeddings routes.
type EmbeddingBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewEmbeddingBinding creates a new EmbeddingBinding backed by the given
// connection.
func NewEmbeddingBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *EmbeddingBinding {
	return &EmbeddingBinding{logger: log, conn: conn}
}

// refuse logs a request the binding refuses before any call and returns err.
func (b *EmbeddingBinding) refuse(name string, err error) error {
	b.logger.Error(name+" failed", "error", err)
	return err
}

// embeddingCall runs one EmbeddingClient method on the active connection,
// logging the call and its failure under name. A connection whose transport
// lacks the service fails with EmbeddingTransportUnsupportedError.
func embeddingCall[Req, Res any](b *EmbeddingBinding, name string, req Req,
	call func(transport.EmbeddingClient, context.Context, Req) (*Res, error),
) (*Res, error) {
	b.logger.Debug(name + " called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error(name+" failed", "error", err)
		return nil, err
	}
	ec, err := embeddingClient(cl)
	if err != nil {
		b.logger.Error(name+" failed", "error", err)
		return nil, err
	}
	res, err := call(ec, context.Background(), req)
	if err != nil {
		b.logger.Error(name+" failed", "error", err)
		return nil, err
	}
	return res, nil
}

// EmbeddingEmptyTextsError is returned when an embed request carries no
// text. The binding refuses it before any call, as the server would.
type EmbeddingEmptyTextsError struct{}

// Error returns a human-readable description.
func (e *EmbeddingEmptyTextsError) Error() string {
	return "embedding: texts must not be empty"
}

// Embed embeds the texts in one provider call.
func (b *EmbeddingBinding) Embed(req *transport.EmbedRequest) (*transport.EmbedResponse, error) {
	if req == nil || len(req.Texts) == 0 {
		return nil, b.refuse("Embed", &EmbeddingEmptyTextsError{})
	}
	return embeddingCall(b, "Embed", req, transport.EmbeddingClient.Embed)
}

// BatchEmbed embeds the texts in provider-sized batches.
func (b *EmbeddingBinding) BatchEmbed(req *transport.BatchEmbedRequest) (*transport.BatchEmbedResponse, error) {
	if req == nil || len(req.Texts) == 0 {
		return nil, b.refuse("BatchEmbed", &EmbeddingEmptyTextsError{})
	}
	return embeddingCall(b, "BatchEmbed", req, transport.EmbeddingClient.BatchEmbed)
}

// ListModels lists the models the named provider offers; an empty provider
// selects the server's default provider.
func (b *EmbeddingBinding) ListModels(provider string) (*transport.ListEmbeddingModelsResponse, error) {
	return embeddingCall(b, "ListModels", provider, transport.EmbeddingClient.ListEmbeddingModels)
}
