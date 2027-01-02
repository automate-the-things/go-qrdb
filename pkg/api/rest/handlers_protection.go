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
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// handleTenantProtectionReport handles GET /v1/tenants/{id}/protection: how
// the tenant's store is protected, as this node sees it. The caller is
// authorized here, by the rule of the tenant's barrier/status, so the read
// answers while the barrier is sealed.
func (s *Server) handleTenantProtectionReport(w http.ResponseWriter, r *http.Request) {
	if s.protection == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "protection report"})
		return
	}
	id := r.PathValue("id")
	if id == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "id"})
		return
	}
	if err := s.authorizeTenantBarrierSealedOp(r.Context(), id, permission.TenantBarrierStatus); err != nil {
		writeAuthzErrorJSON(w, err)
		return
	}
	report, err := s.protection.TenantStore(r.Context(), id)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, report)
}

// handleVolumePoolProtectionReport handles GET
// /v1/volume-pools/{pool}/protection: how the pool's volumes are protected on
// this node. The route's permission is the check.
func (s *Server) handleVolumePoolProtectionReport(w http.ResponseWriter, r *http.Request) {
	if s.protection == nil || s.protection.VolumePools == nil || s.protection.VolumeProviders == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "protection report"})
		return
	}
	pool := r.PathValue("pool")
	if pool == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "pool"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), volumePoolRequestTimeout)
	defer cancel()
	report, err := s.protection.VolumePool(ctx, pool)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, report)
}
