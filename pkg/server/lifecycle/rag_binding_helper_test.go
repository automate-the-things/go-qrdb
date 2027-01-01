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

package lifecycle_test

import (
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// nodeRAGRegistry resolves every (tenant, database) to the node's own KV and
// vector services -- the single-database registry a server would build over
// this node's service set, standing in for it where no server is started.
type nodeRAGRegistry struct {
	service.Registry
	node *lifecycle.Node
}

func (r *nodeRAGRegistry) KVService(string, string) (service.KVServicer, error) {
	return r.node.KV, nil
}

func (r *nodeRAGRegistry) VectorService(string, string) (service.VectorServicer, error) {
	return r.node.Vector, nil
}

// bindNodeRAG binds the node's RAG pipeline to nodeRAGRegistry, as the server
// binds it to its registry at start. It does nothing for a node without RAG.
func bindNodeRAG(node *lifecycle.Node) {
	if binder, ok := node.RAG.(service.RAGRegistryBinder); ok {
		binder.BindRegistry(&nodeRAGRegistry{node: node}, service.RAGUnauthenticatedTenant(tenantid.System))
	}
}
