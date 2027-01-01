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

// setSystemNodeRequestTimeout bounds the system-node endpoint: one read of the
// cluster's membership and one replicated-store write.
const setSystemNodeRequestTimeout = 10 * time.Second

// setSystemNodeRequest is the JSON payload for POST
// /v1/cluster/members/system-node. SystemNode is a pointer so that a payload
// that does not say the value is refused rather than read as false.
type setSystemNodeRequest struct {
	ReplicaID  uint64 `json:"replica_id"`
	SystemNode *bool  `json:"system_node"`
}

// handleSetSystemNode handles POST /v1/cluster/members/system-node: records on
// the member's admission whether its node is one of the system tenant's own. A
// withdrawal runs on the system shard's leader; leader forwarding follows the
// same pattern as handleMembershipAdd.
func (s *Server) handleSetSystemNode(w http.ResponseWriter, r *http.Request) {
	setter, ok := s.adminSvc.(service.SystemNodeSetter)
	if !ok {
		writeErrorJSON(w, http.StatusNotImplemented, &service.ClusterJoinTokenNotConfiguredError{})
		return
	}

	body, ok := readBoundedBody(w, r, maxControlPlaneRequestBytes)
	if !ok {
		return
	}

	var req setSystemNodeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	if req.ReplicaID == 0 {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "replica_id"})
		return
	}
	if req.SystemNode == nil {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "system_node"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), setSystemNodeRequestTimeout)
	defer cancel()
	if err := setter.SetSystemNode(ctx, req.ReplicaID, *req.SystemNode); err != nil {
		if s.tryForwardWrite(w, r, body, err) {
			return
		}
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, okResponse{Status: "ok"})
}
