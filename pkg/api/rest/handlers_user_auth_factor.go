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
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// User auth factor REST handlers (M14)
//
// Routes:
//   POST   /v1/users/factors                  -> Add
//   GET    /v1/users/factors/list?user_id=N   -> List
//   GET    /v1/users/factors/{factor_id}      -> Get
//   DELETE /v1/users/factors/{factor_id}      -> Remove (force=true via query)
//   PUT    /v1/users/factors/{factor_id}/label -> Relabel
//   POST   /v1/users/factors/rotate           -> Rotate
//   POST   /v1/users/factors/delete           -> Delete (hard delete)
//   POST   /v1/users/factors/login            -> Login resolution
// ---------------------------------------------------------------------------

// handleUserAuthFactorAdd handles POST /v1/users/factors.
func (s *Server) handleUserAuthFactorAdd(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	var req transport.AuthFactorAddRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	factor := userAuthFactorFromRequest(&req)
	version, err := service.AddAuthFactor(r.Context(), s.userAuthFactorSvc, req.UserID, factor, req.Condition())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, transport.AuthFactorAddResponse{Factor: userAuthFactorToRecord(factor), FactorSetVersion: version})
}

// handleUserAuthFactorList handles GET /v1/users/factors/list?user_id=N.
func (s *Server) handleUserAuthFactorList(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	uid, err := strconv.ParseUint(r.URL.Query().Get("user_id"), 10, 64)
	if err != nil || uid == 0 {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "user_id"})
		return
	}
	factors, version, err := service.ListAuthFactors(r.Context(), s.userAuthFactorSvc, uid)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	resp := transport.AuthFactorListResponse{
		Factors:          make([]transport.AuthFactorRecord, len(factors)),
		Total:            len(factors),
		FactorSetVersion: version,
	}
	for i, f := range factors {
		resp.Factors[i] = userAuthFactorToRecord(f)
	}
	writeJSON(w, resp)
}

// handleUserAuthFactorRotate handles POST /v1/users/factors/rotate.
func (s *Server) handleUserAuthFactorRotate(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	var req transport.AuthFactorRotateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	if err := req.Validate(); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	newFactor := userAuthFactorFromRequest(&req.NewFactor)
	if err := s.userAuthFactorSvc.Rotate(r.Context(), req.OldFactorID, newFactor); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, transport.AuthFactorRotateResponse{NewFactor: userAuthFactorToRecord(newFactor)})
}

// handleUserAuthFactorDelete handles POST /v1/users/factors/delete.
func (s *Server) handleUserAuthFactorDelete(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	var req transport.AuthFactorDeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	if err := s.userAuthFactorSvc.Delete(r.Context(), req.FactorID, req.Force); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, transport.AuthFactorDeleteResponse{Status: "deleted"})
}

// handleUserAuthFactorLogin handles POST /v1/users/factors/login.
func (s *Server) handleUserAuthFactorLogin(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	var req transport.AuthFactorLoginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	resp, err := s.resolveUserAuthFactorLogin(r.Context(), &req)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, resp)
}

// handleUserAuthFactorByPath dispatches GET / DELETE / PUT requests against
// /v1/users/factors/{factor_id}[/label].
func (s *Server) handleUserAuthFactorByPath(w http.ResponseWriter, r *http.Request) {
	if s.userAuthFactorSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "user_authfactor"})
		return
	}
	const prefix = "/v1/users/factors/"
	suffix := r.URL.Path[len(prefix):]
	parts := strings.SplitN(suffix, "/", 2)
	factorID := parts[0]
	if factorID == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "factor_id"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		factor, err := s.userAuthFactorSvc.Get(r.Context(), factorID)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		writeJSON(w, transport.AuthFactorGetResponse{Factor: userAuthFactorToRecord(factor)})
	case http.MethodDelete:
		force := r.URL.Query().Get("force") == "true"
		if err := s.userAuthFactorSvc.Remove(r.Context(), factorID, force); err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		writeJSON(w, transport.AuthFactorRemoveResponse{Status: "revoked"})
	case http.MethodPut:
		if len(parts) != 2 || parts[1] != "label" {
			http.NotFound(w, r)
			return
		}
		var req transport.AuthFactorRelabelRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
			return
		}
		if err := s.userAuthFactorSvc.Relabel(r.Context(), factorID, req.Label); err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		factor, err := s.userAuthFactorSvc.Get(r.Context(), factorID)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		writeJSON(w, transport.AuthFactorRelabelResponse{Factor: userAuthFactorToRecord(factor)})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// resolveUserAuthFactorLogin performs the user lookup if the rest server has
// a user service wired; otherwise it falls back to returning the resolved
// factor with bare identifiers.
func (s *Server) resolveUserAuthFactorLogin(ctx context.Context, req *transport.AuthFactorLoginRequest) (*transport.AuthFactorLoginResponse, error) {
	t := auth.AuthFactorType(req.Type)
	factor, err := s.userAuthFactorSvc.LookupByCredentialKey(ctx, t, req.LookupKey)
	if err != nil {
		return nil, err
	}
	resp := &transport.AuthFactorLoginResponse{
		UserID: factor.UserID,
		Active: true,
		Factor: userAuthFactorToRecord(factor),
	}
	// Enrich the response from the user service, when wired. The factor login
	// yields only the user ID; the wire contract also carries the username,
	// tenant, role set, and whether the account can authenticate. Resolve the user record by ID
	// (pkg/user keys users by the same uint64 as AuthFactor.UserID) and
	// populate those fields. Enrichment is best-effort: a lookup failure
	// leaves the base identifiers intact rather than failing an otherwise
	// successful login.
	if s.userSvc != nil && factor.UserID != 0 {
		if u, uErr := s.userSvc.GetUser(ctx, factor.UserID); uErr == nil && u != nil {
			resp.Username = u.Username
			resp.TenantID = u.TenantID
			resp.Roles = u.RoleIDs
			resp.Active = u.CanAuthenticate()
		}
	}
	return resp, nil
}

// userAuthFactorFromRequest builds an auth.AuthFactor from a wire request.
func userAuthFactorFromRequest(req *transport.AuthFactorAddRequest) *auth.AuthFactor {
	return &auth.AuthFactor{
		UserID:         req.UserID,
		Type:           auth.AuthFactorType(req.Type),
		Label:          req.Label,
		Credential:     req.Credential,
		SPKICredential: req.SPKICredential,
		Metadata:       req.Metadata,
		CreatedBy:      req.CreatedBy,
	}
}

// userAuthFactorToRecord projects an auth.AuthFactor into the wire shape.
func userAuthFactorToRecord(f *auth.AuthFactor) transport.AuthFactorRecord {
	if f == nil {
		return transport.AuthFactorRecord{}
	}
	return transport.AuthFactorRecord{
		ID:             f.ID,
		UserID:         f.UserID,
		Type:           string(f.Type),
		Label:          f.Label,
		Credential:     f.Credential,
		SPKICredential: f.SPKICredential,
		Metadata:       f.Metadata,
		RegisteredAt:   f.RegisteredAt,
		LastUsedAt:     f.LastUsedAt,
		RevokedAt:      f.RevokedAt,
		CreatedBy:      f.CreatedBy,
	}
}
