// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
