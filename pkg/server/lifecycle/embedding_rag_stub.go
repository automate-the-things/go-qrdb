//go:build !qrdb_vector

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

package lifecycle

import (
	"log/slog"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// buildEmbeddingAndRAG is a no-op stub used when the qrdb_vector build tag is
// absent. It always returns (nil, nil, nil) so that the lifecycle package
// compiles without the embedding or rag packages, keeping the binary lean
// for deployments that do not require vector functionality.
func buildEmbeddingAndRAG(
	_ qrdbconfig.EmbeddingConfig,
	_ qrdbconfig.RAGConfig,
	_ service.VectorServicer,
	_ service.KVServicer,
	_ service.Host,
	_ *slog.Logger,
) (service.EmbeddingServicer, service.RAGServicer, error) {
	return nil, nil, nil
}
