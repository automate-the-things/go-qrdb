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

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// featureWithdrawRequest is the body of POST /admin/features/withdraw.
type featureWithdrawRequest struct {
	Feature string `json:"feature"`
}

// handleWithdrawFeature handles POST /admin/features/withdraw: this node's
// system-shard replica withdraws the named cluster feature's activation, and
// the feature's decision record is returned. A committed activation is
// refused as a failed precondition and a feature this node does not gate as
// an invalid argument, each with its structured-refusal reason. The route
// requires admin:feature_withdraw, which is ScopeCross: system tenant only.
func (s *Server) handleWithdrawFeature(w http.ResponseWriter, r *http.Request) {
	withdrawer, ok := s.adminSvc.(service.FeatureWithdrawer)
	if !ok {
		writeErrorJSON(w, http.StatusNotImplemented, &service.FeatureWithdrawUnsupportedError{})
		return
	}
	body, ok := readBoundedBody(w, r, maxControlPlaneRequestBytes)
	if !ok {
		return
	}
	var req featureWithdrawRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()

	resp, err := withdrawer.WithdrawFeature(ctx, feature.Feature(req.Feature))
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, resp)
}
