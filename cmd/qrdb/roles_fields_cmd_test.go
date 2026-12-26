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
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// roleFields are a role's four descriptive fields.
type roleFields struct {
	displayName, description string
	attributes, metadata     map[string]string
}

func fieldsOf(r *transport.Role) roleFields {
	return roleFields{r.DisplayName, r.Description, r.Attributes, r.Metadata}
}

func (f roleFields) equal(o roleFields) bool {
	return f.displayName == o.displayName && f.description == o.description &&
		maps.Equal(f.attributes, o.attributes) && maps.Equal(f.metadata, o.metadata)
}

// rolesCLI drives "qrdb roles" against a real role store behind the embedded
// transport.
type rolesCLI struct {
	t     *testing.T
	store role.RoleServicer
}

func newRolesCLI(t *testing.T) *rolesCLI {
	t.Helper()
	store, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatal(err)
	}
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), embedded.WithRoleService(store))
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
	return &rolesCLI{t: t, store: store}
}

// run executes "qrdb roles <args>" in format and returns what it printed.
func (c *rolesCLI) run(format string, args ...string) (string, error) {
	c.t.Helper()
	outputFormat = format
	var buf bytes.Buffer
	outputWriter = &buf
	cmd := newRolesCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return buf.String(), err
}

// mustRole executes "qrdb roles <args>" and returns the role it printed.
func (c *rolesCLI) mustRole(args ...string) *transport.Role {
	c.t.Helper()
	out, err := c.run("json", args...)
	if err != nil {
		c.t.Fatalf("qrdb roles %v: %v\noutput: %s", args, err, out)
	}
	var r transport.Role
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		c.t.Fatalf("qrdb roles %v: decode %q: %v", args, out, err)
	}
	return &r
}

// createFull creates a role with every descriptive field set and returns its
// ID and the fields.
func (c *rolesCLI) createFull() (string, roleFields) {
	c.t.Helper()
	want := roleFields{
		displayName: "Site Reliability",
		description: "on call, all regions",
		attributes:  map[string]string{"clearance": "secret", "Expr": "a=b"},
		metadata:    map[string]string{"owner": "sre", "note": ""},
	}
	r := c.mustRole("create", "--name", "sre", "--permissions", "users:read",
		"--display-name", "Site Reliability", "--description", "on call, all regions",
		"--attribute", "clearance=secret", "--attribute", "Expr=a=b",
		"--metadata", "owner=sre", "--metadata", "note=")
	if got := fieldsOf(r); !got.equal(want) {
		c.t.Fatalf("create printed %+v, want %+v", got, want)
	}
	return r.ID, want
}

// TestRolesCommand_Fields sets, reads, leaves, replaces and clears a role's
// descriptive fields with the "qrdb roles" flags.
func TestRolesCommand_Fields(t *testing.T) {
	t.Run("create and read back", func(t *testing.T) {
		c := newRolesCLI(t)
		id, want := c.createFull()
		for _, args := range [][]string{{"get", id}, {"get-by-name", "sre"}} {
			if got := fieldsOf(c.mustRole(args...)); !got.equal(want) {
				t.Errorf("roles %v = %+v, want %+v", args, got, want)
			}
		}
	})

	t.Run("create without the flags", func(t *testing.T) {
		c := newRolesCLI(t)
		r := c.mustRole("create", "--name", "plain", "--permissions", "users:read")
		if got := fieldsOf(r); !got.equal(roleFields{}) {
			t.Errorf("a role created without the flags carries %+v", got)
		}
		out, err := c.run("table", "get", r.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, label := range []string{"DisplayName:", "Description:", "Attributes:", "Metadata:"} {
			if strings.Contains(out, label) {
				t.Errorf("a role with no fields prints %q:\n%s", label, out)
			}
		}
	})

	// Each update names one field, or none, so any other field that moves is a
	// flag the command sent without being given it.
	updates := []struct {
		name string
		args []string
		edit func(*roleFields)
	}{
		{"no field flag", []string{"--name", "renamed"}, func(*roleFields) {}},
		{"replace display name", []string{"--display-name", "SRE"}, func(f *roleFields) { f.displayName = "SRE" }},
		{"clear display name", []string{"--display-name", ""}, func(f *roleFields) { f.displayName = "" }},
		{"replace description", []string{"--description", "days"}, func(f *roleFields) { f.description = "days" }},
		{"clear description", []string{"--description="}, func(f *roleFields) { f.description = "" }},
		{"replace attributes", []string{"--attribute", "region=eu"}, func(f *roleFields) { f.attributes = map[string]string{"region": "eu"} }},
		{"clear attributes", []string{"--attribute", ""}, func(f *roleFields) { f.attributes = nil }},
		{"replace metadata", []string{"--metadata", "a=1", "--metadata", "b=2"}, func(f *roleFields) { f.metadata = map[string]string{"a": "1", "b": "2"} }},
		{"clear metadata", []string{"--metadata="}, func(f *roleFields) { f.metadata = nil }},
	}
	for _, tc := range updates {
		t.Run("update/"+tc.name, func(t *testing.T) {
			c := newRolesCLI(t)
			id, want := c.createFull()
			tc.edit(&want)
			if got := fieldsOf(c.mustRole(append([]string{"update", id}, tc.args...)...)); !got.equal(want) {
				t.Errorf("update %q printed %+v, want %+v", tc.args, got, want)
			}
			if got := fieldsOf(c.mustRole("get", id)); !got.equal(want) {
				t.Errorf("get after update %q = %+v, want %+v", tc.args, got, want)
			}
		})
	}

	t.Run("text output", func(t *testing.T) {
		c := newRolesCLI(t)
		id, _ := c.createFull()
		if _, err := c.run("table", "update", id, "--display-name", "a\x1b[2Jb"); err != nil {
			t.Fatal(err)
		}
		out, err := c.run("table", "get", id)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{
			`DisplayName: "a\x1b[2Jb"`,
			`Description: "on call, all regions"`,
			`Attributes:  "Expr"="a=b", "clearance"="secret"`,
			`Metadata:    "note"="", "owner"="sre"`,
		} {
			if !strings.Contains(out, want+"\n") {
				t.Errorf("get output lacks %s:\n%s", want, out)
			}
		}
	})
}

// TestRolesCommand_FieldsRefused gives the field flags values that must be
// refused, and checks that no refusal wrote anything.
func TestRolesCommand_FieldsRefused(t *testing.T) {
	for _, flag := range []string{"attribute", "metadata"} {
		for _, values := range [][]string{{"novalue"}, {"=v"}, {"a=1", ""}, {"", "a=1"}} {
			var args []string
			for _, v := range values {
				args = append(args, "--"+flag, v)
			}
			c := newRolesCLI(t)
			id, want := c.createFull()
			for _, verb := range [][]string{{"update", id}, {"create", "--name", "second", "--permissions", "users:read"}} {
				_, err := c.run("json", append(verb, args...)...)
				var fe *InvalidFlagValueError
				if !errors.As(err, &fe) || fe.Flag != flag {
					t.Errorf("roles %s %q = %v, want *InvalidFlagValueError for %s", verb[0], args, err, flag)
				}
			}
			c.assertOnly(id, want)
		}
	}

	// A value over the store's limit reaches the store and is refused there.
	c := newRolesCLI(t)
	id, want := c.createFull()
	_, err := c.run("json", "update", id, "--description", strings.Repeat("d", 1025), "--display-name", "new")
	var ve *role.ValidationError
	if !errors.As(err, &ve) {
		t.Errorf("a description over the limit = %v, want *role.ValidationError", err)
	}
	c.assertOnly(id, want)
}

// assertOnly checks that the store holds the role id, unchanged, and no other.
func (c *rolesCLI) assertOnly(id string, want roleFields) {
	c.t.Helper()
	if got := fieldsOf(c.mustRole("get", id)); !got.equal(want) {
		c.t.Errorf("a refused command changed the role: %+v, want %+v", got, want)
	}
	if out, err := c.run("json", "get-by-name", "second"); err == nil {
		c.t.Errorf("a refused create stored a role: %s", out)
	}
}
