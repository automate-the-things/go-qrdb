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

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// unsealDatabaseRequest is the JSON payload for POST /v1/databases/{name}/unseal.
type unsealDatabaseRequest struct {
	Secret string `json:"secret"`
}

// databaseBarrierStatusResponse is the JSON representation of a database
// barrier's status.
type databaseBarrierStatusResponse struct {
	Sealed         bool                             `json:"sealed"`
	Strategy       string                           `json:"strategy"`
	HardwareBacked bool                             `json:"hardware_backed"`
	InitializedAt  string                           `json:"initialized_at,omitempty"`
	ClusterSeal    *clusterseal.Report              `json:"cluster_seal"`
	KeyProvider    *tenant.BarrierKeyProviderStatus `json:"key_provider,omitempty"`
}

// handleSealDatabase handles POST /v1/databases/{name}/seal -- seals the
// database's encryption barrier. Returns 204 No Content on success.
func (s *Server) handleSealDatabase(w http.ResponseWriter, r *http.Request, name string) {
	if err := s.databaseSvc.SealDatabase(r.Context(), name); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleUnsealDatabase handles POST /v1/databases/{name}/unseal -- unseals the
// database's encryption barrier with the supplied secret. A barrier that names
// a key reference takes none: an empty request asks its key provider. Returns
// 204 No Content on success.
func (s *Server) handleUnsealDatabase(w http.ResponseWriter, r *http.Request, name string) {
	var req unsealDatabaseRequest
	if r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
			return
		}
	}
	creds, err := seal.CredentialsFor(r.Context(), []byte(req.Secret))
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	defer seal.DestroyCredentials(creds)
	if err := s.databaseSvc.UnsealDatabase(r.Context(), name, creds); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleDatabaseBarrierStatus handles GET /v1/databases/{name}/barrier/status --
// reports the sealed/initialized state and active strategy metadata.
func (s *Server) handleDatabaseBarrierStatus(w http.ResponseWriter, r *http.Request, name string) {
	st, err := s.databaseSvc.DatabaseBarrierStatus(r.Context(), name)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	resp := databaseBarrierStatusResponse{
		Sealed:         st.Sealed,
		Strategy:       string(st.Strategy),
		HardwareBacked: st.HardwareBacked,
		ClusterSeal:    clusterSealOrInactive(st.ClusterSeal),
		KeyProvider:    st.KeyProvider,
	}
	if !st.InitializedAt.IsZero() {
		resp.InitializedAt = st.InitializedAt.UTC().Format("2006-01-02T15:04:05Z07:00")
	}
	writeJSON(w, resp)
}
