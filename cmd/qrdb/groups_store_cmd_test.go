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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// groupsCLI drives "qrdb groups" against real user, role and group stores
// behind the embedded transport.
type groupsCLI struct {
	t     *testing.T
	users user.UserServicer
}

func newGroupsCLI(t *testing.T) *groupsCLI {
	t.Helper()
	gen, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatal(err)
	}
	users, err := user.NewStore(kvstore.NewMemoryKVStore(), gen)
	if err != nil {
		t.Fatal(err)
	}
	roles, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatal(err)
	}
	members, err := user.NewGroupMembership(users)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := group.NewStore(kvstore.NewMemoryKVStore(), group.WithRoleLookup(roles), group.WithMemberRevoker(members))
	if err != nil {
		t.Fatal(err)
	}
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(),
		embedded.WithUserService(users), embedded.WithRoleService(roles), embedded.WithGroupService(groups))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client = sdkClient
	return &groupsCLI{t: t, users: users}
}

// run executes "qrdb groups <args>" in format and returns what it printed.
func (c *groupsCLI) run(format string, args ...string) (string, error) {
	c.t.Helper()
	outputFormat = format
	var buf bytes.Buffer
	outputWriter = &buf
	cmd := newGroupsCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return buf.String(), err
}

func (c *groupsCLI) mustRun(format string, args ...string) string {
	c.t.Helper()
	out, err := c.run(format, args...)
	if err != nil {
		c.t.Fatalf("qrdb groups %v: %v\noutput: %s", args, err, out)
	}
	return out
}

func TestGroupsCmd_LifecycleAgainstRealStores(t *testing.T) {
	c := newGroupsCLI(t)

	var created transport.Group
	if err := json.Unmarshal([]byte(c.mustRun("json", "create", "--name", "eng", "--description", "engineering")), &created); err != nil {
		t.Fatalf("decode create: %v", err)
	}
	if created.ID == "" || created.Name != "eng" || created.Description != "engineering" {
		t.Fatalf("create = %+v, want eng/engineering", created)
	}

	out := c.mustRun("table", "get", created.ID)
	for _, want := range []string{"ID:          " + created.ID, "Name:        eng", "Description: engineering"} {
		if !strings.Contains(out, want) {
			t.Fatalf("get output %q lacks %q", out, want)
		}
	}
	if out := c.mustRun("yaml", "get-by-name", "eng"); !strings.Contains(out, created.ID) {
		t.Fatalf("get-by-name yaml %q lacks the group id", out)
	}

	out = c.mustRun("table", "update", created.ID, "--name", "platform", "--description", "platform team", "--roles", "")
	if !strings.Contains(out, "Name:        platform") || !strings.Contains(out, "Description: platform team") {
		t.Fatalf("update output %q, want the renamed group", out)
	}

	if _, err := c.run("table", "create", "--name", "second"); err != nil {
		t.Fatalf("create second: %v", err)
	}
	out = c.mustRun("table", "list", "--page-size", "1")
	if !strings.Contains(out, "Total: 2 (more results available)") {
		t.Fatalf("list output %q, want a paged total", out)
	}
	var page transport.ListGroupsResponse
	if err := json.Unmarshal([]byte(c.mustRun("json", "list")), &page); err != nil || page.Total != 2 {
		t.Fatalf("list json = %+v, %v; want 2 groups", page, err)
	}
	if out := c.mustRun("yaml", "list"); !strings.Contains(out, "platform") || !strings.Contains(out, "second") {
		t.Fatalf("list yaml %q lacks both groups", out)
	}

	alice, err := c.users.CreateUser(context.Background(), &user.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: created.TenantID})
	if err != nil {
		t.Fatal(err)
	}
	uid := strconv.FormatUint(alice.ID, 10)
	if out := c.mustRun("table", "add-member", "--user", uid, "--group", created.ID); !strings.Contains(out, "OK") {
		t.Fatalf("add-member output %q, want OK", out)
	}
	if out := c.mustRun("table", "members", created.ID); !strings.Contains(out, uid) || !strings.Contains(out, "alice") {
		t.Fatalf("members table %q lacks alice", out)
	}
	var ms transport.ListGroupMembersResponse
	if err := json.Unmarshal([]byte(c.mustRun("json", "members", created.ID)), &ms); err != nil || len(ms.Members) != 1 || ms.Members[0].UserID != alice.ID {
		t.Fatalf("members json = %+v, %v; want alice", ms, err)
	}
	if out := c.mustRun("yaml", "members", created.ID); !strings.Contains(out, "alice") {
		t.Fatalf("members yaml %q lacks alice", out)
	}
	if out := c.mustRun("table", "remove-member", "--user", uid, "--group", created.ID); !strings.Contains(out, "OK") {
		t.Fatalf("remove-member output %q, want OK", out)
	}

	if out := c.mustRun("table", "delete", created.ID); !strings.Contains(out, "OK") {
		t.Fatalf("delete output %q, want OK", out)
	}
	var nf *group.GroupNotFoundError
	if _, err := c.run("table", "get", created.ID); !errors.As(err, &nf) {
		t.Fatalf("get after delete: err = %v, want *GroupNotFoundError", err)
	}
}

// Every subcommand returns the store's refusal and prints nothing.
func TestGroupsCmd_StoreRefusalsReturned(t *testing.T) {
	c := newGroupsCLI(t)
	const missing = "00000000-0000-0000-0000-000000000000"

	cases := map[string][]string{
		"create":        {"create", "--name", "eng", "--roles", "no-such-role"},
		"get":           {"get", missing},
		"get-by-name":   {"get-by-name", "nope"},
		"update":        {"update", missing, "--name", "x"},
		"delete":        {"delete", missing},
		"list":          {"list", "--tenant-id", "bad tenant id!"},
		"add-member":    {"add-member", "--user", "7", "--group", missing},
		"remove-member": {"remove-member", "--user", "7", "--group", missing},
		"members":       {"members", missing},
		"bad user id":   {"add-member", "--user", "seven", "--group", missing},
		"bad user id 2": {"remove-member", "--user", "-1", "--group", missing},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			out, err := c.run("table", args...)
			if err == nil {
				t.Fatalf("qrdb groups %v succeeded with %q, want an error", args, out)
			}
			if out != "" {
				t.Fatalf("qrdb groups %v printed %q on failure", args, out)
			}
		})
	}
}
