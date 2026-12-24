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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMemberAddStatus pins every member-identity refusal to its HTTP status,
// and anything else a failed add returns to 500.
func TestMemberAddStatus(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{&service.MemberIdentityError{Err: &cluster.MemberIdentityFormatError{Identity: "x"}}, http.StatusBadRequest},
		{&service.MemberIdentityError{Err: &cluster.MemberIdentityConflictError{ReplicaID: 2}}, http.StatusConflict},
		{&service.MemberIdentityError{Err: &cluster.MemberIdentityUnknownError{ReplicaID: 4}}, http.StatusPreconditionFailed},
		{&service.MemberIdentityError{Err: &cluster.MembershipReadError{Err: errors.New("no leader")}}, http.StatusServiceUnavailable},
		{&service.MembershipError{Op: "add", Err: errors.New("raft")}, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		if got := membershipChangeStatus(tc.err); got != tc.want {
			t.Errorf("membershipChangeStatus(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

// TestHandler_MembershipAdd_CarriesIdentity pins that POST /membership/add
// hands the body's identity to the admin service.
func TestHandler_MembershipAdd_CarriesIdentity(t *testing.T) {
	adminSvc := &mockAdminService{}
	srv := NewServer(&mockKVService{}, adminSvc, "127.0.0.1:0")

	identity := "spki:" + strings.Repeat("ab", 32)
	body := `{"shard_id":1,"replica_id":4,"address":"10.0.0.4:63001","identity":"` + identity + `"}`
	rec := httptest.NewRecorder()
	srv.dispatch(rec, httptest.NewRequest(http.MethodPost, "/membership/add", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if adminSvc.addIdentity != identity {
		t.Fatalf("admin service received identity %q, want %q", adminSvc.addIdentity, identity)
	}
}
