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
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// handleRewrapCredentialKey serves POST /v1/credentials/rewrap-key. The body
// is empty or {}: a field in it is refused, because no key and no wrapper is
// taken from a caller.
func (s *Server) handleRewrapCredentialKey(w http.ResponseWriter, r *http.Request) {
	ks, err := service.CredentialKeys(s.credentialSvc)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	if !decodeOptionalJSON(w, r, &struct{}{}) {
		return
	}
	if err := ks.RewrapCredentialKey(r.Context()); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleCredentialKeyStatus serves GET /v1/credentials/key-status.
func (s *Server) handleCredentialKeyStatus(w http.ResponseWriter, r *http.Request) {
	ks, err := service.CredentialKeys(s.credentialSvc)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	wrappings, err := ks.CredentialKeyStatus(r.Context())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	resp := transport.CredentialKeyStatusResponse{Wrappings: make([]transport.CredentialKeyWrapping, 0, len(wrappings))}
	for _, k := range wrappings {
		resp.Wrappings = append(resp.Wrappings, transport.CredentialKeyWrapping{
			ReplicaID: k.ReplicaID,
			TenantID:  k.TenantID,
			Wrapper:   k.Wrapper,
			CreatedAt: k.CreatedAt.UTC(),
		})
	}
	writeJSON(w, resp)
}
