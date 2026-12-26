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
	"encoding/json"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// nodeCompactionRequest is the request body of PUT /admin/node-compaction:
// the platform's node-keyspace compaction policy. An absent compaction turns
// the policy off.
type nodeCompactionRequest struct {
	Compaction *compactionConfigJSON `json:"compaction"`
}

// nodeCompactionResponse is the response body of GET and PUT
// /admin/node-compaction: the policy in force, absent when there is none.
type nodeCompactionResponse struct {
	Compaction *transport.DatabaseCompactionConfig `json:"compaction,omitempty"`
}

// handleGetNodeCompaction handles GET /admin/node-compaction. The route
// requires admin:node_compaction, which is ScopeCross: system tenant only.
func (s *Server) handleGetNodeCompaction(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()

	policy, err := s.adminSvc.NodeCompaction(ctx)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, nodeCompactionResponse{Compaction: dbwire.Compaction(policy)})
}

// handleSetNodeCompaction handles PUT /admin/node-compaction: it sets the
// platform's node-keyspace compaction policy and answers with the policy
// now in force. The route requires admin:node_compaction (ScopeCross).
func (s *Server) handleSetNodeCompaction(w http.ResponseWriter, r *http.Request) {
	var req nodeCompactionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()

	policy := compactionConfigFromJSON(req.Compaction)
	if err := s.adminSvc.SetNodeCompaction(ctx, policy); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, nodeCompactionResponse{Compaction: dbwire.Compaction(policy.Normalized())})
}
