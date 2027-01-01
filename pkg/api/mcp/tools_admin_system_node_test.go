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
	"errors"
	"fmt"
	"testing"
	"time"

	mcpserver "github.com/mark3labs/mcp-go/server"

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

type systemNodeHandler = func(service.AdminServicer) mcpserver.ToolHandlerFunc

// Every admission carries the mark to the service as the request says it, and
// one that does not say it carries none.
func TestSystemNodeTools_ReachTheService(t *testing.T) {
	for want, call := range map[string]struct {
		tool    string
		handler systemNodeHandler
		args    map[string]any
	}{
		"token n1 true":        {"qrdb_mint_join_token", handleMintJoinToken, map[string]any{"node_id": "n1", "system_node": true}},
		"token n1 false":       {"qrdb_mint_join_token", handleMintJoinToken, map[string]any{"node_id": "n1"}},
		"approval r1 n1 true":  {"qrdb_approve_join_request", handleApproveJoinRequest, map[string]any{"id": "r1", "node_id": "n1", "system_node": true}},
		"approval r1 n1 false": {"qrdb_approve_join_request", handleApproveJoinRequest, map[string]any{"id": "r1", "node_id": "n1"}},
		"member 4 true":        {"qrdb_set_system_node", handleSetSystemNode, map[string]any{"replica_id": "4", "system_node": true}},
		"member 4 false":       {"qrdb_set_system_node", handleSetSystemNode, map[string]any{"replica_id": "4", "system_node": false}},
		"member 9007199254740993 true": {"qrdb_set_system_node", handleSetSystemNode,
			map[string]any{"replica_id": "9007199254740993", "system_node": true}},
	} {
		t.Run(want, func(t *testing.T) {
			admin := &systemNodeAdmin{}
			res, err := call.handler(admin)(context.Background(), buildCallToolRequest(t, call.tool, call.args))
			if err != nil || res.IsError {
				t.Fatalf("%s = (%v, %v)", call.tool, res, err)
			}
			if admin.got != want {
				t.Fatalf("service got %q, want %q", admin.got, want)
			}
		})
	}
}

// A value that is no boolean is refused rather than read as false.
func TestSystemNodeTools_ValueThatIsNoBooleanRefused(t *testing.T) {
	args := map[string]any{"id": "r1", "node_id": "n1", "replica_id": "4", "system_node": "yes"}
	for tool, handler := range map[string]systemNodeHandler{
		"qrdb_mint_join_token":      handleMintJoinToken,
		"qrdb_approve_join_request": handleApproveJoinRequest,
		"qrdb_set_system_node":      handleSetSystemNode,
	} {
		t.Run(tool, func(t *testing.T) {
			admin := &systemNodeAdmin{}
			_, err := handler(admin)(context.Background(), buildCallToolRequest(t, tool, args))
			var argument *ToolArgumentError
			if !errors.As(err, &argument) || argument.Argument != "system_node" || admin.got != "" {
				t.Fatalf("err = %v, service got %q; want *ToolArgumentError for system_node", err, admin.got)
			}
		})
	}
}

func TestSetSystemNodeTool_Refusals(t *testing.T) {
	const tool = "qrdb_set_system_node"
	for missing, args := range map[string]map[string]any{
		"replica_id":  {"system_node": true},
		"system_node": {"replica_id": "4"},
	} {
		admin := &systemNodeAdmin{}
		res, err := handleSetSystemNode(admin)(context.Background(), buildCallToolRequest(t, tool, args))
		if err != nil || !res.IsError || resultText(t, res) != missing+" is required" || admin.got != "" {
			t.Fatalf("without %s = (%+v, %v), service got %q", missing, res, err, admin.got)
		}
	}
	// A JSON number is read as a float64, which cannot hold every uint64.
	for _, id := range []any{4, uint64(9007199254740993), "0", "-4", "4.0", "node-4"} {
		admin := &systemNodeAdmin{}
		args := map[string]any{"replica_id": id, "system_node": true}
		res, err := handleSetSystemNode(admin)(context.Background(), buildCallToolRequest(t, tool, args))
		if err != nil || !res.IsError || admin.got != "" {
			t.Fatalf("replica_id %v = (%+v, %v), service got %q; want a refusal", id, res, err, admin.got)
		}
	}
	args := map[string]any{"replica_id": "4", "system_node": true}
	_, err := handleSetSystemNode(&systemNodeAdmin{err: errors.New("store the mark")})(context.Background(), buildCallToolRequest(t, tool, args))
	assertToolErr(t, err, tool)
	_, err = handleSetSystemNode(&mockAdminService{})(context.Background(), buildCallToolRequest(t, tool, args))
	assertToolErr(t, err, tool)
}
