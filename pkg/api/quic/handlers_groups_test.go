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

package quic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func quicGroupCall(t *testing.T, h func(context.Context, []byte) ([]byte, error), req any, out any) {
	t.Helper()
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := h(tenant.WithTenantID(context.Background(), "acme"), payload)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if out != nil {
		if err := json.Unmarshal(resp, out); err != nil {
			t.Fatalf("decode %s: %v", resp, err)
		}
	}
}

func TestGroupHandlers_LifecycleAndMembership(t *testing.T) {
	gen, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatal(err)
	}
	users, err := user.NewStore(kvstore.NewMemoryKVStore(), gen)
	if err != nil {
		t.Fatal(err)
	}
	members, err := user.NewGroupMembership(users)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := group.NewStore(kvstore.NewMemoryKVStore(), group.WithMemberRevoker(members))
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(nil, nil, "localhost:0", WithUserService(users), WithGroupService(groups))

	var g groupWireResponse
	quicGroupCall(t, s.handleCreateGroup, createGroupWireRequest{TenantID: "acme", Name: "eng"}, &g)
	if g.ID == "" || g.TenantID != "acme" {
		t.Fatalf("create = %+v", g)
	}
	quicGroupCall(t, s.handleGetGroup, groupIDWireRequest{ID: g.ID}, nil)
	quicGroupCall(t, s.handleGetGroupByName, getGroupByNameWireRequest{TenantID: "acme", Name: "eng"}, nil)
	desc := "engineering"
	quicGroupCall(t, s.handleUpdateGroup, updateGroupWireRequest{ID: g.ID, Description: &desc}, nil)
	var list listGroupsWireResponse
	quicGroupCall(t, s.handleListGroups, listGroupsWireRequest{TenantID: "acme"}, &list)
	if list.Total != 1 || list.Groups[0].Description != desc {
		t.Fatalf("list = %+v", list)
	}

	alice, err := users.CreateUser(context.Background(), &user.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	quicGroupCall(t, s.handleAddGroupMember, groupMemberWireRequest{UserID: group.MemberID(alice.ID), GroupID: g.ID}, nil)
	var ms listGroupMembersWireResponse
	quicGroupCall(t, s.handleListGroupMembers, groupMemberWireRequest{GroupID: g.ID}, &ms)
	if len(ms.Members) != 1 || ms.Members[0].UserID != alice.ID {
		t.Fatalf("members = %+v", ms)
	}
	// userID crosses the JSON wire as a decimal string; a JSON number is refused.
	listPayload, err := json.Marshal(groupMemberWireRequest{GroupID: g.ID})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := s.handleListGroupMembers(tenant.WithTenantID(context.Background(), "acme"), listPayload)
	if err != nil {
		t.Fatal(err)
	}
	if wantCell := fmt.Sprintf(`"userID":"%d"`, alice.ID); !bytes.Contains(raw, []byte(wantCell)) {
		t.Fatalf("members body = %s, want %s", raw, wantCell)
	}
	numeric := []byte(fmt.Sprintf(`{"userID":%d,"groupID":%q}`, alice.ID, g.ID))
	if _, err := s.handleRemoveGroupMember(tenant.WithTenantID(context.Background(), "acme"), numeric); err == nil {
		t.Fatal("remove with a numeric userID succeeded, want a decode refusal")
	}
	// A service principal's record id names no user: it joins no group.
	principal := []byte(fmt.Sprintf(`{"userID":"7d9f2c5e-3a61-4b8e-9a51-0c6f2d1e8b47","groupID":%q}`, g.ID))
	var notUser *group.MemberNotUserError
	if _, err := s.handleAddGroupMember(tenant.WithTenantID(context.Background(), "acme"), principal); !errors.As(err, &notUser) {
		t.Fatalf("a service principal as a member = %v, want *group.MemberNotUserError", err)
	}
	quicGroupCall(t, s.handleRemoveGroupMember, groupMemberWireRequest{UserID: group.MemberID(alice.ID), GroupID: g.ID}, nil)
	var st statusWireResponse
	quicGroupCall(t, s.handleDeleteGroup, groupIDWireRequest{ID: g.ID}, &st)
	if st.Status != "ok" {
		t.Fatalf("delete status = %q", st.Status)
	}
	payload, _ := json.Marshal(groupIDWireRequest{ID: g.ID})
	var nf *group.GroupNotFoundError
	if _, err := s.handleGetGroup(tenant.WithTenantID(context.Background(), "acme"), payload); !errors.As(err, &nf) {
		t.Fatalf("get deleted: %v, want *GroupNotFoundError", err)
	}
}

func TestGroupHandlers_NotConfigured(t *testing.T) {
	s := NewServer(nil, nil, "localhost:0")
	var nc *ServiceNotConfiguredError
	if _, err := s.handleCreateGroup(context.Background(), []byte(`{"name":"eng"}`)); !errors.As(err, &nc) {
		t.Fatalf("create without stores: %v, want *ServiceNotConfiguredError", err)
	}
}
