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

import "net/http"

// configInitializedResponse is the JSON payload returned by
// GET /v1/config/initialized.
type configInitializedResponse struct {
	Initialized bool `json:"initialized"`
}

// handleConfigInitialized handles GET /v1/config/initialized -- returns
// whether the server has completed first-run setup (barrier initialized). A
// barrier status that cannot be read is answered as an error: the setup is
// then unknown, not undone.
func (s *Server) handleConfigInitialized(w http.ResponseWriter, r *http.Request) {
	if s.barrierSvc == nil {
		writeJSON(w, configInitializedResponse{Initialized: false})
		return
	}

	info, err := s.barrierSvc.BarrierStatus(r.Context())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	// A node with sealing disabled runs over a barrier nobody initialized.
	writeJSON(w, configInitializedResponse{
		Initialized: info.Initialized && !info.SealDisabled,
	})
}
