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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleCredentialService serves the lifecycle verbs on top of the plain
// credential mock and records what each was asked.
type lifecycleCredentialService struct {
	*mockCredentialService
	err      error
	op       string
	name     string
	versions []uint64
	md       map[string]string
	info     *credentials.CredentialInfo
}

func (l *lifecycleCredentialService) CredentialSoftDelete(_ context.Context, name string) error {
	l.op, l.name = "soft-delete", name
	return l.err
}

func (l *lifecycleCredentialService) CredentialUndelete(_ context.Context, name string) error {
	l.op, l.name = "undelete", name
	return l.err
}

func (l *lifecycleCredentialService) CredentialDestroyVersions(_ context.Context, name string, versions ...uint64) error {
	l.op, l.name, l.versions = "destroy", name, versions
	return l.err
}

func (l *lifecycleCredentialService) CredentialSetMetadata(_ context.Context, name string, md map[string]string) error {
	l.op, l.name, l.md = "metadata", name, md
	return l.err
}

func (l *lifecycleCredentialService) CredentialDescribe(_ context.Context, name string) (*credentials.CredentialInfo, error) {
	l.op, l.name = "describe", name
	if l.err != nil {
		return nil, l.err
	}
	return l.info, nil
}

func newMCPLifecycleFake() *lifecycleCredentialService {
	return &lifecycleCredentialService{
		mockCredentialService: &mockCredentialService{},
		info:                  &credentials.CredentialInfo{Name: "db"},
	}
}

// lifecycleToolOps maps each lifecycle tool to the verb the service sees.
var lifecycleToolOps = map[string]string{
	toolNameCredentialSoftDelete:      "soft-delete",
	toolNameCredentialUndelete:        "undelete",
	toolNameCredentialDestroyVersions: "destroy",
	toolNameCredentialSetMetadata:     "metadata",
	toolNameCredentialDescribe:        "describe",
}

func lifecycleCall(t *testing.T, svc *lifecycleCredentialService, tool string, args map[string]any) (*mcp.CallToolResult, error) {
	t.Helper()
	h := handleCredentialLifecycle(svc, tool)
	return h(context.Background(), mcp.CallToolRequest{Params: mcp.CallToolParams{Name: tool, Arguments: args}})
}

func lifecycleText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	if res == nil || len(res.Content) == 0 {
		t.Fatalf("empty result: %+v", res)
	}
	tc, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("content = %T, want TextContent", res.Content[0])
	}
	return tc.Text
}

func TestCredentialLifecycleTools_RegisteredWithPermissions(t *testing.T) {
	want := map[string]permission.Permission{
		toolNameCredentialSoftDelete:      permission.CredentialsDelete,
		toolNameCredentialUndelete:        permission.CredentialsDelete,
		toolNameCredentialDestroyVersions: permission.CredentialsDelete,
		toolNameCredentialSetMetadata:     permission.CredentialsStore,
		toolNameCredentialDescribe:        permission.CredentialsListVersions,
	}
	tools := credentialLifecycleTools(newMCPLifecycleFake())
	if len(tools) != len(want) {
		t.Fatalf("got %d tools, want %d", len(tools), len(want))
	}
	for _, tl := range tools {
		perm, ok := want[tl.Tool.Name]
		if !ok {
			t.Fatalf("unexpected tool %q", tl.Tool.Name)
		}
		if tl.Perm != perm {
			t.Fatalf("%s: perm = %v, want %v", tl.Tool.Name, tl.Perm, perm)
		}
		if tl.Handler == nil {
			t.Fatalf("%s: no handler", tl.Tool.Name)
		}
		found := false
		for _, r := range tl.Tool.InputSchema.Required {
			if r == "name" {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s: name is not required", tl.Tool.Name)
		}
	}
	// The lifecycle tools are part of the credential tool set.
	names := map[string]bool{}
	for _, tl := range credentialTools(newMCPLifecycleFake()) {
		names[tl.Tool.Name] = true
	}
	for name := range want {
		if !names[name] {
			t.Fatalf("credentialTools lacks %s", name)
		}
	}
}

func TestCredentialLifecycleTool_ForwardsTheRequest(t *testing.T) {
	for tool, op := range lifecycleToolOps {
		t.Run(tool, func(t *testing.T) {
			l := newMCPLifecycleFake()
			args := map[string]any{"name": "db"}
			switch op {
			case "destroy":
				args["versions"] = []any{2, 7}
			case "metadata":
				args["metadata"] = map[string]any{"owner": "ops"}
			}
			res, err := lifecycleCall(t, l, tool, args)
			if err != nil {
				t.Fatalf("handler: %v", err)
			}
			if res.IsError {
				t.Fatalf("tool error: %s", lifecycleText(t, res))
			}
			if l.op != op || l.name != "db" {
				t.Fatalf("service saw op %q name %q", l.op, l.name)
			}
			switch op {
			case "destroy":
				if len(l.versions) != 2 || l.versions[0] != 2 || l.versions[1] != 7 {
					t.Fatalf("versions = %v, want [2 7]", l.versions)
				}
			case "metadata":
				if len(l.md) != 1 || l.md["owner"] != "ops" {
					t.Fatalf("metadata = %v", l.md)
				}
			case "describe":
			default:
				if got := lifecycleText(t, res); got != "ok" {
					t.Fatalf("result = %q, want ok", got)
				}
			}
		})
	}
}

func TestCredentialLifecycleTool_DestroyWithoutVersionsDestroysAll(t *testing.T) {
	l := newMCPLifecycleFake()
	if _, err := lifecycleCall(t, l, toolNameCredentialDestroyVersions, map[string]any{"name": "db"}); err != nil {
		t.Fatal(err)
	}
	if l.op != "destroy" || len(l.versions) != 0 {
		t.Fatalf("op %q versions %v, want destroy with none", l.op, l.versions)
	}
}

func TestCredentialLifecycleTool_MissingNameRefused(t *testing.T) {
	for tool := range lifecycleToolOps {
		l := newMCPLifecycleFake()
		res, err := lifecycleCall(t, l, tool, map[string]any{})
		if err != nil {
			t.Fatalf("%s: err = %v", tool, err)
		}
		if !res.IsError || lifecycleText(t, res) != "name is required" {
			t.Fatalf("%s: result = %+v, want name is required", tool, res)
		}
		if l.op != "" {
			t.Fatalf("%s: service called without a name", tool)
		}
	}
}

func TestCredentialLifecycleTool_BadArgumentsRefused(t *testing.T) {
	for tool := range lifecycleToolOps {
		l := newMCPLifecycleFake()
		res, err := lifecycleCall(t, l, tool, map[string]any{"name": "db", "versions": "not-a-list"})
		if err != nil {
			t.Fatalf("%s: err = %v", tool, err)
		}
		if !res.IsError {
			t.Fatalf("%s: want a tool error for bad arguments", tool)
		}
		if l.op != "" {
			t.Fatalf("%s: service called with bad arguments", tool)
		}
	}
}

func TestCredentialLifecycleTool_UnmarshalableArgumentsAreToolError(t *testing.T) {
	l := newMCPLifecycleFake()
	_, err := lifecycleCall(t, l, toolNameCredentialSoftDelete, map[string]any{"name": make(chan int)})
	var te *ToolError
	if !errors.As(err, &te) || te.Tool != toolNameCredentialSoftDelete {
		t.Fatalf("err = %v, want *ToolError for %s", err, toolNameCredentialSoftDelete)
	}
}

// TestCredentialLifecycleTool_MisspelledSelectorRefused: "version" in place of
// "versions" on the destroy tool would decode as no versions, which destroys
// every retained version. The unknown name is refused and nothing is destroyed.
func TestCredentialLifecycleTool_MisspelledSelectorRefused(t *testing.T) {
	l := newMCPLifecycleFake()
	res, err := lifecycleCall(t, l, toolNameCredentialDestroyVersions, map[string]any{"name": "db", "version": []any{2}})
	if err != nil {
		t.Fatalf("err = %v, want a tool result error", err)
	}
	if !res.IsError || !strings.Contains(lifecycleText(t, res), "version") {
		t.Fatalf("want the unknown argument refused, got %+v", res)
	}
	if l.op != "" {
		t.Fatalf("service called (%q, versions %v) with a misspelled selector", l.op, l.versions)
	}
	for tool := range lifecycleToolOps {
		l := newMCPLifecycleFake()
		res, err := lifecycleCall(t, l, tool, map[string]any{"name": "db", "label": "x"})
		if err != nil || !res.IsError || l.op != "" {
			t.Fatalf("%s: unknown argument not refused (err %v, res %+v, op %q)", tool, err, res, l.op)
		}
	}
}

func TestCredentialLifecycleTool_ServiceErrorIsToolError(t *testing.T) {
	for tool := range lifecycleToolOps {
		l := newMCPLifecycleFake()
		l.err = credentials.ErrCredentialDeleted
		res, err := lifecycleCall(t, l, tool, map[string]any{"name": "db"})
		var te *ToolError
		if res != nil || !errors.As(err, &te) || te.Tool != tool || !errors.Is(err, credentials.ErrCredentialDeleted) {
			t.Fatalf("%s: got (%v, %v), want ToolError wrapping ErrCredentialDeleted", tool, res, err)
		}
	}
}

func TestCredentialLifecycleTool_PlainServiceNotSupported(t *testing.T) {
	for tool := range lifecycleToolOps {
		h := handleCredentialLifecycle(&mockCredentialService{}, tool)
		_, err := h(context.Background(), mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: map[string]any{"name": "db"}}})
		if !errors.Is(err, credentials.ErrStrategyNotSupported) {
			t.Fatalf("%s: err = %v, want ErrStrategyNotSupported", tool, err)
		}
	}
}

func TestCredentialDescribeTool_EncodesState(t *testing.T) {
	deleted := time.Date(2026, 11, 3, 8, 30, 0, 0, time.FixedZone("x", -7200))
	l := newMCPLifecycleFake()
	l.info = &credentials.CredentialInfo{
		Name:           "db",
		CurrentVersion: 6,
		DeletedAt:      deleted,
		Destroyed:      []uint64{1, 2},
		Metadata:       map[string]string{"owner": "ops"},
	}
	res, err := lifecycleCall(t, l, toolNameCredentialDescribe, map[string]any{"name": "db"})
	if err != nil {
		t.Fatal(err)
	}
	var resp transport.CredentialDescribeResponse
	if err := json.Unmarshal([]byte(lifecycleText(t, res)), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Name != "db" || resp.CurrentVersion != 6 || len(resp.Destroyed) != 2 || resp.Metadata["owner"] != "ops" {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.DeletedAt == nil || !resp.DeletedAt.Equal(deleted) || resp.DeletedAt.Location() != time.UTC {
		t.Fatalf("DeletedAt = %v, want %v in UTC", resp.DeletedAt, deleted)
	}

	// A live credential carries no deleted_at.
	l.info.DeletedAt = time.Time{}
	res, err = lifecycleCall(t, l, toolNameCredentialDescribe, map[string]any{"name": "db"})
	if err != nil {
		t.Fatal(err)
	}
	resp = transport.CredentialDescribeResponse{}
	if err := json.Unmarshal([]byte(lifecycleText(t, res)), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.DeletedAt != nil {
		t.Fatalf("DeletedAt = %v, want nil", resp.DeletedAt)
	}
}
