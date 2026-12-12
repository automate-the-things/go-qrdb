// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// lifecycleToolRecorder is a fake MCP server for the credential lifecycle
// tools: it records each call's tool name and arguments and answers with a
// configurable text or tool error.
type lifecycleToolRecorder struct {
	mu       sync.Mutex
	tool     string
	args     map[string]any
	reply    string
	toolFail string
}

func (r *lifecycleToolRecorder) last() (string, map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tool, r.args
}

var lifecycleToolNames = []string{
	"qrdb_credential_soft_delete",
	"qrdb_credential_undelete",
	"qrdb_credential_destroy_versions",
	"qrdb_credential_set_metadata",
	"qrdb_credential_describe",
}

// connectLifecycleRecorder serves the lifecycle tools from rec in process
// and returns a connected SDK transport.
func connectLifecycleRecorder(t *testing.T, rec *lifecycleToolRecorder) *Transport {
	t.Helper()
	return connectToolRecorder(t, rec, lifecycleToolNames...)
}

// connectToolRecorder serves the named tools from rec in process and
// returns a connected SDK transport.
func connectToolRecorder(t *testing.T, rec *lifecycleToolRecorder, tools ...string) *Transport {
	t.Helper()
	srv := mcpserver.NewMCPServer("qrdb-recorder", "1.0.0", mcpserver.WithToolCapabilities(false))
	for _, name := range tools {
		name := name
		srv.AddTool(mcp.NewTool(name), func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			rec.mu.Lock()
			defer rec.mu.Unlock()
			rec.tool = name
			rec.args = req.GetArguments()
			if rec.toolFail != "" {
				return mcp.NewToolResultError(rec.toolFail), nil
			}
			reply := rec.reply
			if reply == "" {
				reply = "ok"
			}
			return mcp.NewToolResultText(reply), nil
		})
	}
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func TestCredentialLifecycle_ToolNamesAndArguments(t *testing.T) {
	rec := &lifecycleToolRecorder{}
	tr := connectLifecycleRecorder(t, rec)
	ctx := context.Background()

	cases := []struct {
		name     string
		call     func() error
		wantTool string
		wantArgs string
	}{
		{"soft delete", func() error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "db"})
		}, "qrdb_credential_soft_delete", `{"name":"db"}`},
		{"undelete", func() error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "db"})
		}, "qrdb_credential_undelete", `{"name":"db"}`},
		{"destroy all versions", func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db"})
		}, "qrdb_credential_destroy_versions", `{"name":"db"}`},
		{"destroy named versions", func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db", Versions: []uint64{1, 3}})
		}, "qrdb_credential_destroy_versions", `{"name":"db","versions":[1,3]}`},
		{"set nil metadata", func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db"})
		}, "qrdb_credential_set_metadata", `{"metadata":{},"name":"db"}`},
		{"set metadata", func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db", Metadata: map[string]string{"owner": "ops"}})
		}, "qrdb_credential_set_metadata", `{"metadata":{"owner":"ops"},"name":"db"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err != nil {
				t.Fatalf("call: %v", err)
			}
			tool, args := rec.last()
			if tool != tc.wantTool {
				t.Errorf("tool = %q, want %q", tool, tc.wantTool)
			}
			got, err := json.Marshal(args)
			if err != nil {
				t.Fatalf("marshal args: %v", err)
			}
			if string(got) != tc.wantArgs {
				t.Errorf("args = %s, want %s", got, tc.wantArgs)
			}
		})
	}
}

func TestCredentialDescribe_DecodesResponse(t *testing.T) {
	rec := &lifecycleToolRecorder{reply: `{"name":"db","current_version":4,"destroyed":[1,2],"metadata":{"owner":"ops"}}`}
	tr := connectLifecycleRecorder(t, rec)

	resp, err := tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db"})
	if err != nil {
		t.Fatalf("CredentialDescribe: %v", err)
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back transport.CredentialDescribeResponse
	if err := json.Unmarshal([]byte(rec.reply), &back); err != nil {
		t.Fatalf("unmarshal reply: %v", err)
	}
	wantRaw, _ := json.Marshal(back)
	if string(raw) != string(wantRaw) {
		t.Errorf("describe = %s, want %s", raw, wantRaw)
	}
	if resp.Name != "db" || len(resp.Metadata) != 1 {
		t.Errorf("describe = %+v", resp)
	}
	tool, args := rec.last()
	if tool != "qrdb_credential_describe" || args["name"] != "db" {
		t.Errorf("server saw tool=%q args=%v", tool, args)
	}
}

func TestCredentialDescribe_BadJSON(t *testing.T) {
	tr := connectLifecycleRecorder(t, &lifecycleToolRecorder{reply: "not json"})

	resp, err := tr.CredentialDescribe(context.Background(), &transport.CredentialDescribeRequest{Name: "db"})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Method != "CredentialDescribe" {
		t.Fatalf("expected CredentialDescribe *transport.RequestError, got %T: %v", err, err)
	}
	var decErr *jsonDecodeError
	if !errors.As(err, &decErr) {
		t.Errorf("expected *jsonDecodeError inside, got %v", err)
	}
	if resp != nil {
		t.Error("a failed describe returned a response")
	}
}

func TestCredentialLifecycle_ToolError(t *testing.T) {
	tr := connectLifecycleRecorder(t, &lifecycleToolRecorder{toolFail: "credential not found"})
	ctx := context.Background()

	calls := map[string]func() error{
		"CredentialSoftDelete": func() error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "db"})
		},
		"CredentialUndelete": func() error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "db"})
		},
		"CredentialDestroyVersions": func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db"})
		},
		"CredentialSetMetadata": func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db"})
		},
		"CredentialDescribe": func() error {
			_, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: "db"})
			return err
		},
	}
	for method, call := range calls {
		var reqErr *transport.RequestError
		if err := call(); !errors.As(err, &reqErr) || reqErr.Method != method {
			t.Errorf("%s: expected *transport.RequestError for %s, got %T: %v", method, method, err, err)
		}
	}
}

func TestCredentialLifecycle_NilRequest(t *testing.T) {
	rec := &lifecycleToolRecorder{}
	tr := connectLifecycleRecorder(t, rec)
	ctx := context.Background()

	calls := map[string]func() error{
		"CredentialSoftDelete":      func() error { return tr.CredentialSoftDelete(ctx, nil) },
		"CredentialUndelete":        func() error { return tr.CredentialUndelete(ctx, nil) },
		"CredentialDestroyVersions": func() error { return tr.CredentialDestroyVersions(ctx, nil) },
		"CredentialSetMetadata":     func() error { return tr.CredentialSetMetadata(ctx, nil) },
		"CredentialDescribe": func() error {
			resp, err := tr.CredentialDescribe(ctx, nil)
			if resp != nil {
				t.Error("nil describe request returned a response")
			}
			return err
		},
	}
	for method, call := range calls {
		var reqErr *transport.RequestError
		if err := call(); !errors.As(err, &reqErr) || reqErr.Method != method {
			t.Errorf("%s: expected *transport.RequestError, got %T: %v", method, err, err)
		}
		var nilErr *nilRequestError
		if err := call(); !errors.As(err, &nilErr) {
			t.Errorf("%s: expected *nilRequestError inside, got %v", method, err)
		}
	}
	if tool, _ := rec.last(); tool != "" {
		t.Errorf("a nil request reached the server as %q", tool)
	}
}

func TestCredentialLifecycle_Closed(t *testing.T) {
	rec := &lifecycleToolRecorder{}
	tr := connectLifecycleRecorder(t, rec)
	_ = tr.Close()
	ctx := context.Background()

	calls := map[string]func() error{
		"CredentialSoftDelete": func() error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: "db"})
		},
		"CredentialUndelete": func() error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: "db"})
		},
		"CredentialDestroyVersions": func() error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: "db"})
		},
		"CredentialSetMetadata": func() error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: "db"})
		},
		"CredentialDescribe": func() error {
			_, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: "db"})
			return err
		},
	}
	for method, call := range calls {
		var closedErr *transport.ClosedError
		if err := call(); !errors.As(err, &closedErr) {
			t.Errorf("%s: expected *transport.ClosedError, got %T: %v", method, err, err)
		}
	}
	if tool, _ := rec.last(); tool != "" {
		t.Errorf("a closed transport reached the server as %q", tool)
	}
}
