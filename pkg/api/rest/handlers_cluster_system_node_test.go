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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// systemNodeAdmin is an admin service that takes the system-node mark on every
// admission, recording each call as text.
type systemNodeAdmin struct {
	mockAdminService
	service.JoinRequestReviewer
	got string
	err error
}

func (a *systemNodeAdmin) MintJoinToken(_ context.Context, nodeID string, _ time.Duration, systemNode bool) (string, time.Time, error) {
	a.got = fmt.Sprintf("token %s %v", nodeID, systemNode)
	return "tok", time.Now(), a.err
}

func (a *systemNodeAdmin) ApproveJoinRequest(_ context.Context, id, nodeID string, systemNode bool) error {
	a.got = fmt.Sprintf("approval %s %s %v", id, nodeID, systemNode)
	return a.err
}

func (a *systemNodeAdmin) SetSystemNode(_ context.Context, replicaID uint64, systemNode bool) error {
	a.got = fmt.Sprintf("member %d %v", replicaID, systemNode)
	return a.err
}

var (
	mintHandler          = func(s *Server) http.HandlerFunc { return s.handleMintJoinToken }
	approveHandler       = func(s *Server) http.HandlerFunc { return s.handleApproveJoinRequest }
	setSystemNodeHandler = func(s *Server) http.HandlerFunc { return s.handleSetSystemNode }
)

// Every admission carries the mark to the service as the request says it, and
// one that does not say it carries none.
func TestHandler_SystemNode_ReachesTheService(t *testing.T) {
	for want, call := range map[string]struct {
		handler func(*Server) http.HandlerFunc
		body    string
	}{
		"token n1 true":        {mintHandler, `{"node_id":"n1","system_node":true}`},
		"token n1 false":       {mintHandler, `{"node_id":"n1"}`},
		"approval r1 n1 true":  {approveHandler, `{"id":"r1","node_id":"n1","system_node":true}`},
		"approval r1 n1 false": {approveHandler, `{"id":"r1","node_id":"n1"}`},
		"member 4 true":        {setSystemNodeHandler, `{"replica_id":4,"system_node":true}`},
		"member 4 false":       {setSystemNodeHandler, `{"replica_id":4,"system_node":false}`},
	} {
		t.Run(want, func(t *testing.T) {
			admin := &systemNodeAdmin{}
			rec := callJoinReview(admin, call.handler, call.body)
			if rec.Code >= http.StatusMultipleChoices {
				t.Fatalf("status = %d body=%q", rec.Code, rec.Body.String())
			}
			if admin.got != want {
				t.Fatalf("service got %q, want %q", admin.got, want)
			}
		})
	}
}

func TestHandler_SetSystemNode_Refusals(t *testing.T) {
	const body = `{"replica_id":9,"system_node":true}`
	for name, tc := range map[string]struct {
		admin  service.AdminServicer
		body   string
		status int
		want   string
	}{
		"malformed body":             {&systemNodeAdmin{}, `{`, http.StatusBadRequest, ""},
		"no replica":                 {&systemNodeAdmin{}, `{"system_node":true}`, http.StatusBadRequest, "replica_id"},
		"no value":                   {&systemNodeAdmin{}, `{"replica_id":9}`, http.StatusBadRequest, "system_node"},
		"a service without the verb": {&mockAdminService{}, body, http.StatusNotImplemented, ""},
		"a number no node has":       {&systemNodeAdmin{err: &service.UnknownReplicaError{ReplicaID: 9}}, body, http.StatusNotFound, ""},
		"a failure of the service":   {&systemNodeAdmin{err: errors.New("boom")}, body, http.StatusInternalServerError, ""},
	} {
		t.Run(name, func(t *testing.T) {
			rec := callJoinReview(tc.admin, setSystemNodeHandler, tc.body)
			if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("status = %d body=%q, want %d naming %q", rec.Code, rec.Body.String(), tc.status, tc.want)
			}
			if admin, ok := tc.admin.(*systemNodeAdmin); ok && tc.status == http.StatusBadRequest && admin.got != "" {
				t.Fatalf("a refused request reached the service: %q", admin.got)
			}
		})
	}
}
