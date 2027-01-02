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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestHandleVectorUpdateNamespace_Success(t *testing.T) {
	var got *service.UpdateNamespaceRequest
	svc := &mockVectorService{
		updateNamespaceFn: func(_ context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			got = req
			return &service.UpdateNamespaceResponse{Namespace: req.Namespace, RequiresRebuild: true, Success: true, Timestamp: 5}, nil
		},
	}
	handler := findVectorHandler(t, svc, "qrdb_vector_update_namespace")

	result, err := handler(context.Background(), makeReq(map[string]any{
		"namespace":    "embeddings",
		"dimension":    float64(128),
		"index_config": `{"ef_search":"128"}`,
		"metadata":     `{"owner":"search"}`,
	}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.IsError {
		t.Fatalf("unexpected error result: %+v", result)
	}
	if got.Namespace != "embeddings" || got.Dimension != 128 || got.IndexConfig["ef_search"] != "128" || got.Metadata["owner"] != "search" {
		t.Fatalf("service saw %+v", got)
	}
	var resp service.UpdateNamespaceResponse
	if err := json.Unmarshal([]byte(resultText(t, result)), &resp); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if !resp.Success || !resp.RequiresRebuild || resp.Timestamp != 5 {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestHandleVectorUpdateNamespace_InvalidArguments(t *testing.T) {
	cases := map[string]map[string]any{
		"missing namespace":    {},
		"invalid index config": {"namespace": "embeddings", "index_config": "not-json"},
		"invalid metadata":     {"namespace": "embeddings", "metadata": "not-json"},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			handler := findVectorHandler(t, &mockVectorService{}, "qrdb_vector_update_namespace")
			result, err := handler(context.Background(), makeReq(args))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !result.IsError {
				t.Fatal("expected an error result")
			}
		})
	}
}

func TestHandleVectorUpdateNamespace_ServiceError(t *testing.T) {
	refusal := &service.NamespaceNotFoundError{Namespace: "missing"}
	svc := &mockVectorService{
		updateNamespaceFn: func(context.Context, *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			return nil, refusal
		},
	}
	handler := findVectorHandler(t, svc, "qrdb_vector_update_namespace")

	_, err := handler(context.Background(), makeReq(map[string]any{"namespace": "missing"}))
	if _, ok := errors.AsType[*ToolError](err); !ok {
		t.Fatalf("err = %T, want *ToolError", err)
	}
	if !errors.Is(err, refusal) {
		t.Fatalf("err = %v, want it to wrap the service refusal", err)
	}
}
