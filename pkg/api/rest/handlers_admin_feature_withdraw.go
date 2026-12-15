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
