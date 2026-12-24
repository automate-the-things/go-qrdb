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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// registerRequest is the body of POST /v1/registrations. It carries no
// role or permission: the new account gets the tenant's built-in user role.
type registerRequest struct {
	TenantID string `json:"tenantID"`
	Username string `json:"username"`
	Email    string `json:"email,omitempty"`
	Name     string `json:"name,omitempty"`
	CSRPEM   string `json:"csrPEM"`
	CertPEM  string `json:"certPEM,omitempty"`
	ChainPEM string `json:"chainPEM,omitempty"`
}

// registerResponse is the new account. Certificate is absent when a
// RegistrationGate made the account pending.
type registerResponse struct {
	UserID      uint64                `json:"userID,string"`
	Username    string                `json:"username"`
	TenantID    string                `json:"tenantID"`
	Pending     bool                  `json:"pending"`
	Certificate *enrolledCertResponse `json:"certificate,omitempty"`
}

// handleRegister handles POST /v1/registrations -- PUBLIC: the caller has
// no account yet. RegistrationService enforces the tenant's registration
// mode; an invite_only, unknown or inactive tenant answers with one error.
func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	if s.registration == nil {
		writeErrorJSON(w, mapHTTPError(service.ErrRegistrationClosed), service.ErrRegistrationClosed)
		return
	}
	var req registerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	res, err := s.registration.Register(ctx, &service.RegistrationRequest{
		TenantID: req.TenantID,
		Username: req.Username,
		Email:    req.Email,
		Name:     req.Name,
		CSRPEM:   []byte(req.CSRPEM),
		CertPEM:  []byte(req.CertPEM),
		ChainPEM: []byte(req.ChainPEM),
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	out := registerResponse{UserID: res.UserID, Username: res.Username, TenantID: res.TenantID, Pending: res.Pending}
	if res.Certificate != nil {
		cert := enrolledToResponse(res.Certificate)
		out.Certificate = &cert
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(out)
}
