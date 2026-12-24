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

package quic

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// registerWireRequest is the user.Register payload. It carries no role or
// permission: the new account gets the tenant's built-in user role.
type registerWireRequest struct {
	TenantID string `json:"tenantID"`
	Username string `json:"username"`
	Email    string `json:"email,omitempty"`
	Name     string `json:"name,omitempty"`
	CSRPEM   string `json:"csrPEM"`
	CertPEM  string `json:"certPEM,omitempty"`
	ChainPEM string `json:"chainPEM,omitempty"`
}

// registerWireResponse is the new account; Certificate is absent when a
// RegistrationGate made it pending.
type registerWireResponse struct {
	UserID      uint64                    `json:"userID,string"`
	Username    string                    `json:"username"`
	TenantID    string                    `json:"tenantID"`
	Pending     bool                      `json:"pending"`
	Certificate *enrolledCertWireResponse `json:"certificate,omitempty"`
}

// handleRegister serves the PUBLIC user.Register verb. RegistrationService
// enforces the tenant's registration mode; a node without one is
// invite_only and refuses like an invite_only tenant.
func (s *Server) handleRegister(ctx context.Context, payload []byte) ([]byte, error) {
	if s.registration == nil {
		return nil, service.ErrRegistrationClosed
	}
	var req registerWireRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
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
		return nil, err
	}
	out := registerWireResponse{UserID: res.UserID, Username: res.Username, TenantID: res.TenantID, Pending: res.Pending}
	if e := res.Certificate; e != nil {
		out.Certificate = &enrolledCertWireResponse{
			UserID:     e.UserID,
			Username:   e.Username,
			TenantID:   e.TenantID,
			CertPEM:    string(e.CertPEM),
			Serial:     e.Serial,
			Thumbprint: e.Thumbprint,
			NotAfter:   e.NotAfter,
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return b, nil
}
