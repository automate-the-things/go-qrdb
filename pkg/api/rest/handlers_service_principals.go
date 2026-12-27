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
	"net/http"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// Service principal handlers. Requests and responses are the record's own JSON
// encoding; the store binds every verb to the caller's tenant.

// writeServicePrincipal answers with the record, or with the error's status.
func writeServicePrincipal(w http.ResponseWriter, status int, p *serviceprincipal.ServicePrincipal, err error) {
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	writeJSON(w, p)
}

// handleCreateServicePrincipal handles POST /service-principals.
func (s *Server) handleCreateServicePrincipal(w http.ResponseWriter, r *http.Request) {
	var req serviceprincipal.CreateRequest
	if !decodeIAMRequest(w, r, &req) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	p, err := s.servicePrincipals.Create(ctx, &req)
	writeServicePrincipal(w, http.StatusCreated, p, err)
}

// handleListServicePrincipals handles
// GET /service-principals/list?tenantID=&page=&pageSize=.
func (s *Server) handleListServicePrincipals(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := &serviceprincipal.ListRequest{TenantID: q.Get("tenantID")}
	for _, p := range []struct {
		name string
		dst  *int
	}{{"page", &req.Page}, {"pageSize", &req.PageSize}} {
		v := q.Get(p.name)
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, &InvalidParameterError{Param: p.name, Err: err})
			return
		}
		*p.dst = n
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	resp, err := s.servicePrincipals.List(ctx, req)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, resp)
}

// handleGetServicePrincipal handles GET /service-principals/{id}.
func (s *Server) handleGetServicePrincipal(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	p, err := s.servicePrincipals.Get(ctx, r.PathValue("id"))
	writeServicePrincipal(w, http.StatusOK, p, err)
}

// handleDisableServicePrincipal handles POST /service-principals/{id}/disable.
func (s *Server) handleDisableServicePrincipal(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	p, err := s.servicePrincipals.Disable(ctx, r.PathValue("id"))
	writeServicePrincipal(w, http.StatusOK, p, err)
}

// handleDeleteServicePrincipal handles DELETE /service-principals/{id}.
func (s *Server) handleDeleteServicePrincipal(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	if _, err := s.servicePrincipals.Delete(ctx, r.PathValue("id")); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleBindServicePrincipalCertificate handles
// POST /service-principals/{id}/certificates. The path names the record; an id
// in the body is not read.
func (s *Server) handleBindServicePrincipalCertificate(w http.ResponseWriter, r *http.Request) {
	var req serviceprincipal.BindCertificateRequest
	if !decodeIAMRequest(w, r, &req) {
		return
	}
	req.ID = r.PathValue("id")
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	p, err := s.servicePrincipals.BindCertificate(ctx, &req)
	writeServicePrincipal(w, http.StatusCreated, p, err)
}

// handleCreateServicePrincipalClientCredential handles
// POST /service-principals/{id}/client-credentials. Its answer is the only one
// that carries the secret, so no cache may keep it.
func (s *Server) handleCreateServicePrincipalClientCredential(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	made, err := s.servicePrincipals.CreateClientCredential(ctx, r.PathValue("id"))
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, made)
}

// handleUnbindServicePrincipalCredential handles
// DELETE /service-principals/{id}/credentials/{credentialId}.
func (s *Server) handleUnbindServicePrincipalCredential(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	if _, err := s.servicePrincipals.Unbind(ctx, r.PathValue("id"), r.PathValue("credentialId")); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleBindServicePrincipalRole handles
// PUT /service-principals/{id}/roles/{roleId}. It answers with the record.
func (s *Server) handleBindServicePrincipalRole(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	id := r.PathValue("id")
	p, err := s.servicePrincipals.BindRole(ctx, id, r.PathValue("roleId"), s.authMW.ServiceRoleBinding(s.roleSvc, id))
	writeServicePrincipal(w, http.StatusOK, p, err)
}

// handleUnbindServicePrincipalRole handles
// DELETE /service-principals/{id}/roles/{roleId}. It answers with the record.
func (s *Server) handleUnbindServicePrincipalRole(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	p, err := s.servicePrincipals.UnbindRole(ctx, r.PathValue("id"), r.PathValue("roleId"), s.authMW.ServiceRoleUnbinding())
	writeServicePrincipal(w, http.StatusOK, p, err)
}
