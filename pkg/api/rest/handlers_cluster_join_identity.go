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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// retireJoinIdentityRequestTimeout bounds the retire-identity endpoint: a
// single replicated-store write, never a shard snapshot or a network
// fetch, so it shares the tighter control-plane budget rather than
// backupRequestTimeout.
const retireJoinIdentityRequestTimeout = 10 * time.Second

// retireJoinIdentityRequest is the JSON payload for POST
// /v1/cluster/join-identities/retire. Reason is an optional, free-text
// operator note carried for audit only.
type retireJoinIdentityRequest struct {
	NodeID string `json:"node_id"`
	Reason string `json:"reason,omitempty"`
}

// handleRetireJoinIdentity handles POST /v1/cluster/join-identities/retire:
// permanently refuses any future admission for the admin-named node
// identity. permission.ClusterJoinIdentityRetire (ScopeCross,
// platform-only) gates this route -- see registerRoutes -- so only an
// identity of the system tenant reaches this handler at all.
func (s *Server) handleRetireJoinIdentity(w http.ResponseWriter, r *http.Request) {
	retirer, ok := s.adminSvc.(service.JoinIdentityRetirer)
	if !ok {
		writeErrorJSON(w, http.StatusNotImplemented, &service.ClusterJoinTokenNotConfiguredError{})
		return
	}

	var req retireJoinIdentityRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), retireJoinIdentityRequestTimeout)
	defer cancel()
	if err := retirer.RetireJoinIdentity(ctx, req.NodeID, req.Reason); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, okResponse{Status: "ok"})
}
